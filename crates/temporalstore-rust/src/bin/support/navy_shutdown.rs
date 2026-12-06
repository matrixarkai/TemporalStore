// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::io;
use std::net::{TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

use temporalstore_rust::http::{
    serve_connections, HttpError, HttpRequest, RequestHead, StreamAction, StreamTransfer,
};

pub(super) struct Termination(OwnedFd);

impl Termination {
    /// Install on the main thread before starting workers. Keep the signals blocked
    /// through process exit, including while Navy is flushing.
    pub(super) fn install() -> io::Result<Self> {
        // SAFETY: sigemptyset initializes the set before use. signalfd gives us
        // ownership of a new descriptor, and pthread_sigmask copies the set.
        unsafe {
            let mut mask = std::mem::MaybeUninit::uninit();
            if libc::sigemptyset(mask.as_mut_ptr()) == -1 {
                return Err(io::Error::last_os_error());
            }
            let mut mask = mask.assume_init();
            if libc::sigaddset(&mut mask, libc::SIGTERM) == -1
                || libc::sigaddset(&mut mask, libc::SIGINT) == -1
            {
                return Err(io::Error::last_os_error());
            }
            let fd = libc::signalfd(-1, &mask, libc::SFD_CLOEXEC);
            if fd == -1 {
                return Err(io::Error::last_os_error());
            }
            let fd = OwnedFd::from_raw_fd(fd);
            let error = libc::pthread_sigmask(libc::SIG_BLOCK, &mask, std::ptr::null_mut());
            if error != 0 {
                return Err(io::Error::from_raw_os_error(error));
            }
            Ok(Self(fd))
        }
    }

    pub(super) fn serve<S, H>(
        &self,
        addr: &str,
        stream_handler: S,
        handler: H,
    ) -> Result<(), HttpError>
    where
        S: Fn(&RequestHead, &mut StreamTransfer) -> StreamAction + Send + Sync + 'static,
        H: Fn(HttpRequest) -> (u16, Vec<u8>) + Send + Sync + 'static,
    {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        serve_connections(
            std::iter::from_fn(|| self.accept(&listener).transpose()),
            stream_handler,
            handler,
        )
    }

    fn accept(&self, listener: &TcpListener) -> io::Result<Option<TcpStream>> {
        let mut fds = [
            libc::pollfd {
                fd: self.0.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: listener.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        loop {
            // SAFETY: both descriptors stay owned throughout the call, and fds
            // is writable storage for exactly the two entries passed to poll.
            if unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) } == -1 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(error);
            }
            if fds[0].revents & libc::POLLIN != 0 {
                // Keep termination pending and blocked while the cache drains.
                return Ok(None);
            }
            if fds
                .iter()
                .any(|fd| fd.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0)
            {
                return Err(io::Error::other(
                    "Navy shutdown or HTTP listener poll failed",
                ));
            }
            match listener.accept() {
                // Linux accepted sockets do not inherit O_NONBLOCK.
                Ok((stream, _)) => return Ok(Some(stream)),
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) => {}
                Err(error) => return Err(error),
            }
        }
    }
}
