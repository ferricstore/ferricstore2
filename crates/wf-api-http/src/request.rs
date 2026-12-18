//! A request body as a batch of commands (ADR-038), read as
//! `ferricstore-http` reads it.
//!
//! The `Content-Type` picks the wire form, JSON unless it names
//! `MessagePack`. The body is a map with `commands` and, for the two named
//! envelopes, `encoding`. A command is a list, its name then its
//! arguments, or a descriptor of exactly `command`, `opcode` and
//! `payload`, the option map its opcode's native frame carries.
//!
//! The whole batch is checked before any of it runs, in Elixir's order: a
//! malformed descriptor (the first by place), then the count, then each
//! text command in turn (malformed, or one that needs a connection of its
//! own). A value nests no deeper than a native frame lets it.

#[cfg(test)]
mod tests;

use wf_application::commands::flow::Term;
use wf_wire::operation;

use crate::codec::{json, marker, msgpack};
use crate::error::Refusal;

/// The `Content-Type` of a `MessagePack` body.
const MSGPACK: &str = "application/vnd.ferricstore.commands+msgpack";

/// How deep a native frame's option map nests, itself included
/// (`Term::decode`).
const OPTION_LEVELS: usize = 32;
/// A text command's argument sits inside the `args` list of
/// `COMMAND_EXEC`'s option map.
const ARGUMENT_LEVELS: usize = OPTION_LEVELS.saturating_sub(2);

/// The commands that need a connection of their own (Elixir's
/// connection-scoped and session commands).
const CONNECTION_COMMANDS: [&str; 14] = [
    "AUTH",
    "CLIENT",
    "HELLO",
    "QUIT",
    "SELECT",
    "SUBSCRIBE",
    "UNSUBSCRIBE",
    "PSUBSCRIBE",
    "PUNSUBSCRIBE",
    "MULTI",
    "EXEC",
    "DISCARD",
    "WATCH",
    "UNWATCH",
];

/// How a body is written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wire {
    /// JSON.
    Json,
    /// `MessagePack`.
    MsgPack,
}

impl Wire {
    /// The wire form a `Content-Type` asks for.
    #[must_use]
    pub fn of(content_type: Option<&[u8]>) -> Self {
        let named = content_type
            .and_then(|header| header.split(|byte| *byte == b';').next())
            .is_some_and(|kind| kind.trim_ascii().eq_ignore_ascii_case(MSGPACK.as_bytes()));
        if named { Self::MsgPack } else { Self::Json }
    }

    /// The `Content-Type` of an answer in this form.
    #[must_use]
    pub const fn content_type(self) -> &'static str {
        match self {
            Self::Json => "application/json; charset=utf-8",
            Self::MsgPack => MSGPACK,
        }
    }
}

/// The envelope a batch came in, which its answer goes out in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Encoding {
    /// `{"commands": [...]}`.
    Plain,
    /// `ferricstore-json-v1`.
    JsonV1,
    /// `ferricstore-msgpack-v1`.
    MsgPackV1,
}

impl Encoding {
    /// The name the envelope carries; the plain one has none.
    #[must_use]
    pub const fn name(self) -> Option<&'static str> {
        match self {
            Self::Plain => None,
            Self::JsonV1 => Some("ferricstore-json-v1"),
            Self::MsgPackV1 => Some("ferricstore-msgpack-v1"),
        }
    }
}

/// One command of a batch.
#[derive(Clone, Debug, PartialEq)]
pub enum Command {
    /// Its name and arguments, as `COMMAND_EXEC` carries them.
    Text {
        /// The name, in upper case.
        name: Vec<u8>,
        /// The arguments.
        args: Vec<Term>,
    },
    /// Its name and option map, as its opcode's frame carries them.
    Typed {
        /// The name, as the operation table has it.
        name: &'static str,
        /// The options.
        options: Term,
    },
}

/// A request's commands.
#[derive(Clone, Debug, PartialEq)]
pub struct Batch {
    /// The envelope they came in.
    pub encoding: Encoding,
    /// The commands, in order.
    pub commands: Vec<Command>,
}

/// Whether `value` nests within `levels`, itself included.
fn fits(value: &Term, levels: usize) -> bool {
    let Some(inner) = levels.checked_sub(1) else {
        return false;
    };
    match value {
        Term::List(items) => items.iter().all(|item| fits(item, inner)),
        Term::Map(entries) => entries.iter().all(|(_, entry)| fits(entry, inner)),
        _ => true,
    }
}

/// The envelope's encoding and its commands, not yet checked.
fn envelope(entries: Vec<(Vec<u8>, Term)>) -> Result<(Encoding, Vec<Term>), Refusal> {
    let (mut commands, mut encoding) = (None, None);
    for (key, value) in entries {
        match key.as_slice() {
            b"commands" => commands = Some(value),
            b"encoding" => encoding = Some(value),
            _ => {}
        }
    }
    let commands = commands.ok_or(Refusal::MalformedEnvelope)?;
    let named = |name: Encoding| matches!(&encoding, Some(Term::Bin(given)) if Some(given.as_slice()) == name.name().map(str::as_bytes));
    if named(Encoding::JsonV1) {
        return match marker::unwrap(commands) {
            Some(Term::List(commands)) => Ok((Encoding::JsonV1, commands)),
            _ => Err(Refusal::MalformedBinaryEnvelope),
        };
    }
    let Term::List(commands) = commands else {
        return Err(Refusal::MalformedEnvelope);
    };
    let encoding = if named(Encoding::MsgPackV1) {
        Encoding::MsgPackV1
    } else {
        Encoding::Plain
    };
    Ok((encoding, commands))
}

/// A command's name in upper case, when it is text.
fn upper(name: &[u8]) -> Option<String> {
    std::str::from_utf8(name).ok().map(str::to_ascii_uppercase)
}

/// A descriptor's command: its `command` names what its `opcode` runs, and
/// its `payload` is an option map.
fn described(entries: Vec<(Vec<u8>, Term)>) -> Option<Command> {
    let [first, second, third] = <[(Vec<u8>, Term); 3]>::try_from(entries).ok()?;
    let (mut command, mut opcode, mut payload) = (None, None, None);
    for (key, value) in [first, second, third] {
        match (key.as_slice(), value) {
            (b"command", Term::Bin(name)) => command = upper(&name),
            (b"opcode", Term::Int(code)) => opcode = u16::try_from(code).ok(),
            (b"payload", options @ Term::Map(_)) => payload = Some(options),
            _ => return None,
        }
    }
    let name = operation::command_name(opcode?)?;
    let options = payload?;
    (command? == name && fits(&options, OPTION_LEVELS)).then_some(Command::Typed { name, options })
}

/// A text command: its name, in upper case, and its arguments.
fn texted(items: Vec<Term>, index: usize) -> Result<Command, Refusal> {
    let malformed = Refusal::MalformedCommand { index };
    let mut items = items.into_iter();
    let Some(Term::Bin(name)) = items.next() else {
        return Err(malformed);
    };
    let Some(command) = upper(&name) else {
        return Err(malformed);
    };
    if CONNECTION_COMMANDS.contains(&command.as_str()) {
        return Err(Refusal::UnsupportedCommand { index, command });
    }
    let args: Vec<Term> = items.collect();
    if !args.iter().all(|arg| fits(arg, ARGUMENT_LEVELS)) {
        return Err(malformed);
    }
    Ok(Command::Text {
        name: command.into_bytes(),
        args,
    })
}

/// A command whose descriptor was checked, or a list still to check.
enum Shape {
    Ready(Command),
    List(Vec<Term>),
}

/// The batch `body` holds, of at most `max_commands` commands.
///
/// # Errors
/// The refusal of a body that is not one, as `ferricstore-http` refuses
/// it.
pub fn read(wire: Wire, body: &[u8], max_commands: usize) -> Result<Batch, Refusal> {
    let (decoded, malformed) = match wire {
        Wire::Json => (json::read(body), Refusal::MalformedJson),
        Wire::MsgPack => (msgpack::decode(body), Refusal::MalformedMsgPack),
    };
    let Some(Term::Map(entries)) = decoded else {
        return Err(malformed);
    };
    let (encoding, commands) = envelope(entries)?;
    let shapes = commands
        .into_iter()
        .enumerate()
        .map(|(index, command)| match command {
            Term::List(items) => Ok(Shape::List(items)),
            Term::Map(entries) => described(entries)
                .map(Shape::Ready)
                .ok_or(Refusal::MalformedCommand { index }),
            _ => Err(Refusal::MalformedCommand { index }),
        })
        .collect::<Result<Vec<_>, _>>()?;
    if shapes.len() > max_commands {
        return Err(Refusal::TooManyCommands { max: max_commands });
    }
    let commands = shapes
        .into_iter()
        .enumerate()
        .map(|(index, shape)| match shape {
            Shape::Ready(command) => Ok(command),
            Shape::List(items) => texted(items, index),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Batch { encoding, commands })
}
