//! A bucket for the examples: a small server that speaks as S3 does. It takes
//! every signature.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

type Objects = Mutex<BTreeMap<String, Vec<u8>>>;

/// The bytes that `from-to` names, and what the answer calls them.
fn part(object: &[u8], range: &str) -> Option<(Vec<u8>, String)> {
    let (from, to) = range.strip_prefix("bytes=")?.split_once('-')?;
    let from: usize = from.parse().ok()?;
    let last = object.len().checked_sub(1)?.min(to.parse().ok()?);
    let bytes = object.get(from..=last)?.to_vec();
    Some((bytes, format!("bytes {from}-{last}/{}", object.len())))
}

/// The head and the body of the answer to one request.
fn answer(
    objects: &Objects,
    (line, range): (&str, Option<&str>),
    sent: Vec<u8>,
) -> (String, Vec<u8>) {
    let mut objects = objects.lock().unwrap_or_else(PoisonError::into_inner);
    let mut words = line.split(' ');
    let (method, path) = (words.next(), words.next().unwrap_or_default());
    let tag = "ETag: \"1\"\r\nLast-Modified: Thu, 31 Dec 2026 00:00:00 GMT\r\n";
    match (method, objects.get(path)) {
        (Some("PUT"), _) => {
            objects.insert(path.to_owned(), sent);
            (format!("200 OK\r\n{tag}"), Vec::new())
        }
        (Some("GET"), Some(object)) => match range.and_then(|range| part(object, range)) {
            Some((bytes, told)) => {
                let head = format!("206 Partial Content\r\n{tag}Content-Range: {told}\r\n");
                (head, bytes)
            }
            None => (format!("200 OK\r\n{tag}"), object.clone()),
        },
        (Some("DELETE"), _) => {
            objects.remove(path);
            ("204 No Content\r\n".to_owned(), Vec::new())
        }
        _ => {
            let why = b"<Error><Code>NoSuchKey</Code></Error>".to_vec();
            ("404 Not Found\r\n".to_owned(), why)
        }
    }
}

/// Answers the requests of one connection until it ends.
fn serve(stream: TcpStream, objects: &Objects) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream);
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            return Ok(());
        }
        let (mut length, mut range) = (0, None);
        loop {
            let mut header = String::new();
            reader.read_line(&mut header)?;
            let Some((name, value)) = header.trim_end().split_once(": ") else {
                break;
            };
            match name.to_ascii_lowercase().as_str() {
                "content-length" => length = value.parse().unwrap_or(0),
                "range" => range = Some(value.to_owned()),
                _ => {}
            }
        }
        let mut sent = vec![0; length];
        reader.read_exact(&mut sent)?;
        let (head, body) = answer(objects, (&line, range.as_deref()), sent);
        let length = body.len();
        write!(
            reader.get_mut(),
            "HTTP/1.1 {head}Content-Length: {length}\r\n\r\n"
        )?;
        reader.get_mut().write_all(&body)?;
    }
}

/// Starts one; the port it is at.
pub(super) fn start() -> std::io::Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    let objects = Arc::new(Objects::default());
    thread::spawn(move || {
        for stream in listener.incoming().map_while(Result::ok) {
            let objects = Arc::clone(&objects);
            thread::spawn(move || drop(serve(stream, &objects)));
        }
    });
    Ok(port)
}
