use crate::{Error, Result};
use serde_json::{Map, Value};
use std::io;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpStream, ToSocketAddrs};
use tokio::time::timeout;

const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

/// One authenticated TCP connection. Commands run sequentially on each client.
///
/// Drop the client to close the connection. If a command times out, is cancelled
/// during I/O, or loses the connection, create a new client for future commands.
pub struct Client {
    socket: Option<BufReader<TcpStream>>,
    timeout: Duration,
}

impl Client {
    /// Connects and authenticates with a five-second timeout.
    pub async fn connect(address: impl ToSocketAddrs, api_key: &str) -> Result<Self> {
        Self::connect_with_timeout(address, api_key, DEFAULT_TIMEOUT).await
    }

    /// Sets the total timeout for connecting and authenticating, and for each command.
    pub async fn connect_with_timeout(
        address: impl ToSocketAddrs,
        api_key: &str,
        operation_timeout: Duration,
    ) -> Result<Self> {
        if api_key.is_empty()
            || api_key.trim() != api_key
            || has_frame_separator(api_key)
            || api_key.len() > 4090
        {
            return Err(Error::InvalidInput("invalid API key"));
        }
        if operation_timeout.is_zero() {
            return Err(Error::InvalidInput("timeout must be positive"));
        }

        let socket = timeout(operation_timeout, async {
            let stream = TcpStream::connect(address).await?;
            stream.set_nodelay(true)?;
            let mut socket = BufReader::new(stream);
            let greeting = read_response(&mut socket).await?;
            if greeting.get("auth").and_then(Value::as_str) != Some("required") {
                return Err(Error::InvalidResponse("expected authentication greeting"));
            }

            socket
                .get_mut()
                .write_all(format!("AUTH {api_key}\n").as_bytes())
                .await?;
            let response = read_response(&mut socket).await?;
            match server_error(&response)? {
                Some(message) => Err(Error::Authentication(message)),
                None if response.get("auth").and_then(Value::as_str) == Some("ok") => Ok(socket),
                None => Err(Error::InvalidResponse("expected authentication status")),
            }
        })
        .await
        .map_err(|_| Error::Timeout)??;

        Ok(Self {
            socket: Some(socket),
            timeout: operation_timeout,
        })
    }

    /// Sends one query and returns its JSON fields with integer precision preserved.
    /// Use [Client::write_batch] for multiline batches.
    pub async fn execute(&mut self, command: &str) -> Result<Map<String, Value>> {
        let name = command.split_whitespace().next().unwrap_or_default();
        if has_frame_separator(command)
            || name.is_empty()
            || name.eq_ignore_ascii_case("AUTH")
            || name.eq_ignore_ascii_case("WRITE_BATCH")
        {
            return Err(Error::InvalidInput("expected a single-line query"));
        }
        self.request(format!("{}\n", command.trim())).await
    }

    pub(crate) async fn request(&mut self, frame: String) -> Result<Map<String, Value>> {
        // A dropped request future drops the socket with it. An unread response
        // or a partially written batch would desynchronize the next request.
        let mut socket = self.socket.take().ok_or(Error::Disconnected)?;
        let response = timeout(self.timeout, async {
            socket.get_mut().write_all(frame.as_bytes()).await?;
            read_response(&mut socket).await
        })
        .await
        .map_err(|_| Error::Timeout)??;

        let rejection = server_error(&response)?;
        self.socket = Some(socket);
        match rejection {
            Some(message) => Err(Error::Server(message)),
            None => Ok(response),
        }
    }
}

pub(crate) fn has_frame_separator(value: &str) -> bool {
    value.contains(['\n', '\r', '\0', '\x1f'])
}

async fn read_response(socket: &mut BufReader<TcpStream>) -> Result<Map<String, Value>> {
    let mut line = Vec::new();
    socket
        .take((MAX_RESPONSE_BYTES + 1) as u64)
        .read_until(b'\n', &mut line)
        .await?;
    if line.last() != Some(&b'\n') {
        if line.len() > MAX_RESPONSE_BYTES {
            return Err(Error::ResponseTooLarge);
        }
        return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
    }
    Ok(serde_json::from_slice(&line)?)
}

fn server_error(response: &Map<String, Value>) -> Result<Option<String>> {
    match response.get("error") {
        Some(Value::String(message)) => Ok(Some(message.clone())),
        Some(_) => Err(Error::InvalidResponse("expected a string error message")),
        None => Ok(None),
    }
}
