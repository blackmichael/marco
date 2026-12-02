//! A hand-written HTTP/2 server for the API listener (`--h2c`): the frame
//! and HPACK layers the connection loop reads and writes with.

pub mod conn;
pub mod frame;
pub mod hpack;

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, ReadBuf};
use tokio::net::TcpStream;
use tower::{Layer, ServiceExt};

use crate::fast::{FastSvc, MakeFast};
use crate::peer::Peer;

/// Serves `l`'s connections until the drain stops it: one whose first bytes
/// are HTTP/2's preface on [`conn::serve`], any other (HTTP/1) on hyper, as
/// `axum::serve` would, the fast path in front. Waits for every connection
/// to finish.
pub async fn serve_listener<L>(
    mut l: L,
    make: MakeFast,
    lim: conn::Limits,
    drain: marco_ops::drain::Drain,
) -> io::Result<()>
where
    L: axum::serve::Listener<Io = TcpStream, Addr = Peer>,
{
    let mut stopped = Box::pin(drain.stopped());
    let mut conns = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            (io, peer) = l.accept() => {
                conns.spawn(one(io, peer, make.clone(), lim, drain.clone()));
            }
            Some(_) = conns.join_next(), if !conns.is_empty() => {}
            _ = &mut stopped => break,
        }
    }
    drop(l);
    while conns.join_next().await.is_some() {}
    Ok(())
}

async fn one(mut io: TcpStream, peer: Peer, make: MakeFast, lim: conn::Limits, drain: marco_ops::drain::Drain) {
    use tokio::io::AsyncReadExt;
    let mut prefix = Vec::with_capacity(frame::PREFACE.len());
    let sniff = async {
        let mut b = [0u8; 24];
        while prefix.len() < frame::PREFACE.len() && frame::PREFACE.starts_with(&prefix) {
            let n = io.read(&mut b[..frame::PREFACE.len() - prefix.len()]).await?;
            if n == 0 {
                break;
            }
            prefix.extend_from_slice(&b[..n]);
        }
        io::Result::Ok(())
    };
    match tokio::time::timeout(lim.handshake, sniff).await {
        Ok(Ok(())) => {}
        _ => return,
    }
    let (fast, router) = make.parts();
    // neither HTTP/2's preface nor an HTTP/1 request line: a broken preface (§3.4)
    if prefix.as_slice() != frame::PREFACE && !http1(&prefix) {
        use tokio::io::AsyncWriteExt;
        let mut b = Vec::new();
        frame::put_goaway(&mut b, 0, frame::Code::Protocol);
        let _ = io.write_all(&b).await;
        return;
    }
    if prefix.as_slice() == frame::PREFACE {
        let stop = Box::pin(drain.stopped());
        return conn::serve(io, prefix, peer, fast, router, lim, stop).await;
    }
    if prefix.is_empty() {
        return;
    }
    let svc = FastSvc::new(fast, axum::Extension(axum::extract::ConnectInfo(peer)).layer(router));
    let svc = svc.map_request(|r: http::Request<hyper::body::Incoming>| r.map(axum::body::Body::new));
    let svc = hyper_util::service::TowerToHyperService::new(svc);
    let builder = hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
    let c = builder.serve_connection_with_upgrades(hyper_util::rt::TokioIo::new(Rewind { prefix, at: 0, io }), svc);
    tokio::pin!(c);
    tokio::select! {
        _ = c.as_mut() => {}
        _ = drain.stopped() => {
            c.as_mut().graceful_shutdown();
            let _ = c.await;
        }
    }
}

/// Whether `b` can start an HTTP/1 request: a method this server knows, or
/// too few bytes yet to tell.
fn http1(b: &[u8]) -> bool {
    const METHODS: [&[u8]; 9] =
        [b"GET", b"POST", b"PUT", b"HEAD", b"DELETE", b"OPTIONS", b"PATCH", b"CONNECT", b"TRACE"];
    match b.iter().position(|&c| c == b' ') {
        Some(i) => METHODS.contains(&&b[..i]),
        None => b.len() < 8 && METHODS.iter().any(|m| m.starts_with(b) || b.starts_with(m)),
    }
}

/// A stream with the bytes read off it already put back in front.
struct Rewind {
    prefix: Vec<u8>,
    at: usize,
    io: TcpStream,
}

impl AsyncRead for Rewind {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if self.at < self.prefix.len() {
            let n = (self.prefix.len() - self.at).min(buf.remaining());
            let at = self.at;
            buf.put_slice(&self.prefix[at..at + n]);
            self.at += n;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl tokio::io::AsyncWrite for Rewind {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn http1_or_a_broken_preface() {
        assert!(super::http1(b"GET /healthz HTTP/1.1\r\n"));
        assert!(super::http1(b"POST /marco.v1.Graph/Has HTTP/1.1\r\n"));
        assert!(super::http1(b"GE"));
        assert!(!super::http1(b"INVALID CONNECTION PREFACE\r\n"));
        assert!(!super::http1(b"PRI * HTTP/2.0\r\n\r\nXX\r\n\r\n"));
        assert!(!super::http1(b"\x16\x03\x01\x02\x00\x01\x00\x01\xfc"), "TLS");
    }
}
