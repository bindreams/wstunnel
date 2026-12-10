use bytes::BytesMut;
use log::error;
use parking_lot::Mutex;
use scopeguard::guard;
use std::io::{IsTerminal, Read, Write};
use std::sync::Arc;
use std::{io, thread};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::oneshot;
use tokio::task::LocalSet;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::io::StreamReader;
use tracing::info;

pub async fn run_server() -> Result<((impl AsyncRead, tokio::io::DuplexStream), oneshot::Sender<()>), anyhow::Error> {
    info!("Starting STDIO server. Press ctrl+c twice to exit");

    let stdin = io::stdin();
    // Raw mode applies to the whole console, which a ProxyCommand shares with its ssh: there it would keep ctrl+c from
    // stopping either of them. Only a terminal stdin needs raw mode.
    let stdin_is_terminal = stdin.is_terminal();
    if stdin_is_terminal {
        crossterm::terminal::enable_raw_mode()?;
    }
    let (send, recv) = tokio::sync::mpsc::unbounded_channel();
    let (abort_tx, abort_rx) = oneshot::channel::<()>();
    let abort_rx = Arc::new(Mutex::new(abort_rx));
    let abort_rx2 = abort_rx.clone();
    thread::spawn(move || {
        let _restore_terminal = guard((), move |_| {
            if stdin_is_terminal {
                let _ = crossterm::terminal::disable_raw_mode();
            }
            abort_rx.lock().close();
        });
        let stdin = stdin;
        let mut stdin = stdin.lock();
        let mut buf = [0u8; 65536];

        loop {
            let n = stdin.read(&mut buf).unwrap_or(0);
            // In raw mode a terminal delivers ctrl+c as the byte 3. From a pipe, such as a ProxyCommand's stdin, it
            // is data.
            if n == 0 || (stdin_is_terminal && buf[..n] == [3]) {
                break;
            }
            if let Err(err) = send.send(Result::<_, io::Error>::Ok(BytesMut::from(&buf[..n]))) {
                error!("Failed send inout: {:?}", err);
                break;
            }
        }
    });
    let stdin = StreamReader::new(UnboundedReceiverStream::new(recv));

    let (stdout, mut recv) = tokio::io::duplex(65536);
    let rt = tokio::runtime::Handle::current();
    thread::spawn(move || {
        let task = async move {
            let _restore_terminal = guard((), move |_| {
                if stdin_is_terminal {
                    let _ = crossterm::terminal::disable_raw_mode();
                }
                abort_rx2.lock().close();
            });
            let mut stdout = io::stdout().lock();
            let mut buf = [0u8; 65536];
            loop {
                let Ok(n) = recv.read(&mut buf).await else {
                    break;
                };

                if n == 0 {
                    break;
                }

                if let Err(err) = stdout.write_all(&buf[..n]) {
                    error!("Failed to write to stdout: {:?}", err);
                    break;
                };
                let _ = stdout.flush();
            }
        };

        let local = LocalSet::new();
        local.spawn_local(task);

        rt.block_on(local);
    });

    Ok(((stdin, stdout), abort_tx))
}
