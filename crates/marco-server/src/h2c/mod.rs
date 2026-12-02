//! A hand-written HTTP/2 server for the API listener (`--h2c`): the frame
//! and HPACK layers the connection loop reads and writes with.

pub mod frame;
pub mod hpack;
