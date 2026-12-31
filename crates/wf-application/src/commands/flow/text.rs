//! FLOW commands sent as text through `COMMAND_EXEC` (ADR-014 step 9c), as
//! `Ferricstore.Commands.NativeAstParser` reads them: positional arguments,
//! then named options in any case, each value read by the option's kind.
//! Numbers and booleans among the arguments count as their text, as the
//! Elixir server stringifies them. The result is the typed map the typed
//! opcode would carry, read by the same parsers, so both forms decide and
//! answer alike.

mod batch;
mod options;
mod policy;
mod specs;

use super::term::Term;
use super::{FlowCommand, FlowError, claim};
use options::{Options, Spec, general, partitions, read, signal};

/// A text command, ready for the service.
#[derive(Debug, PartialEq)]
pub enum Parsed {
    /// A claim, for [`claim::parse`] and the queue service.
    Claim(&'static str, Term),
    /// Any other Flow command.
    Command(FlowCommand),
}

/// An argument as the parser reads it: numbers and booleans as text.
fn word(arg: &Term) -> Term {
    match arg {
        Term::Int(value) => Term::text(&value.to_string()),
        Term::Float(value) => Term::text(&value.to_string()),
        Term::Bool(value) => Term::text(if *value { "true" } else { "false" }),
        other => other.clone(),
    }
}

fn arity(name: &str) -> FlowError {
    FlowError::rejected(format!(
        "ERR wrong number of arguments for '{}' command",
        name.to_ascii_lowercase()
    ))
}

/// The options with the positional arguments in front.
fn with(positional: &[(&str, &Term)], mut options: Options) -> Term {
    let mut entries: Vec<(Vec<u8>, Term)> = positional
        .iter()
        .map(|(key, value)| (key.as_bytes().to_vec(), (*value).clone()))
        .collect();
    entries.append(&mut options.0);
    Term::Map(entries)
}

/// `nest_flow_retry_policy/1`: a retry's own limit and target go under
/// `retry`.
fn nest_retry(options: Options) -> Options {
    let (own, rest): (Vec<_>, Vec<_>) = options.0.into_iter().partition(|(key, _)| {
        key.as_slice() == b"max_retries" || key.as_slice() == b"exhausted_to"
    });
    let mut nested = Options(rest);
    if !own.is_empty() {
        nested.push("retry", Term::Map(own));
    }
    nested
}

/// How a command's options after its positional arguments are read.
#[derive(Clone, Copy)]
enum Grammar {
    General(Spec),
    Read(Spec),
    Partitions(Spec),
    Signal,
    Retry,
    Policy,
}

/// One text command: its name, positional keys and option grammar.
struct Form {
    name: &'static str,
    positional: &'static [&'static str],
    grammar: Grammar,
}

const fn form(name: &'static str, positional: &'static [&'static str], grammar: Grammar) -> Form {
    Form {
        name,
        positional,
        grammar,
    }
}

const FORMS: &[Form] = &[
    form("FLOW.CREATE", &["id"], Grammar::General(specs::CREATE)),
    form(
        "FLOW.VALUE.PUT",
        &["value"],
        Grammar::General(specs::VALUE_PUT),
    ),
    form("FLOW.SIGNAL", &["id"], Grammar::Signal),
    form("FLOW.GET", &["id"], Grammar::Read(specs::GET)),
    form("FLOW.POLICY.SET", &["type"], Grammar::Policy),
    form(
        "FLOW.POLICY.GET",
        &["type"],
        Grammar::General(specs::POLICY_GET),
    ),
    form("FLOW.CLAIM_DUE", &["type"], Grammar::Read(specs::CLAIM_DUE)),
    form("FLOW.RECLAIM", &["type"], Grammar::Read(specs::CLAIM_DUE)),
    form(
        "FLOW.EXTEND_LEASE",
        &["id", "lease_token"],
        Grammar::General(specs::EXTEND_LEASE),
    ),
    form(
        "FLOW.COMPLETE",
        &["id", "lease_token"],
        Grammar::General(specs::TERMINAL),
    ),
    form(
        "FLOW.TRANSITION",
        &["id", "from_state", "to_state"],
        Grammar::General(specs::TRANSITION),
    ),
    form("FLOW.RETRY", &["id", "lease_token"], Grammar::Retry),
    form(
        "FLOW.RELEASE",
        &["id", "lease_token"],
        Grammar::General(specs::RELEASE),
    ),
    form(
        "FLOW.FAIL",
        &["id", "lease_token"],
        Grammar::General(specs::FAIL),
    ),
    form("FLOW.CANCEL", &["id"], Grammar::General(specs::CANCEL)),
    form("FLOW.REWIND", &["id"], Grammar::General(specs::REWIND)),
    form("FLOW.FORK", &["id"], Grammar::General(specs::FORK)),
    form("FLOW.FORK.GET", &["group"], Grammar::General(specs::NONE)),
    form(
        "FLOW.FORK.CANCEL",
        &["group"],
        Grammar::General(specs::FORK_CANCEL),
    ),
    form("FLOW.HISTORY", &["id"], Grammar::General(specs::HISTORY)),
    form(
        "FLOW.ATTRIBUTES",
        &["type"],
        Grammar::General(specs::INDEX_QUERY),
    ),
    form(
        "FLOW.ATTRIBUTE_VALUES",
        &["type", "attribute"],
        Grammar::General(specs::INDEX_QUERY),
    ),
    form("FLOW.STATS", &["type"], Grammar::General(specs::STATS)),
    form("FLOW.INFO", &["type"], Grammar::General(specs::PARTITION)),
    form(
        "FLOW.WORKER_HEARTBEAT",
        &["pool", "worker"],
        Grammar::Partitions(specs::WORKER_HEARTBEAT),
    ),
    form(
        "FLOW.WORKER_LEAVE",
        &["pool", "worker"],
        Grammar::General(specs::NONE),
    ),
    form("FLOW.WORKERS", &["pool"], Grammar::General(specs::WORKERS)),
    form(
        "FLOW.ARCHIVE.STATUS",
        &[],
        Grammar::General(specs::ARCHIVE_STATUS),
    ),
    form(
        "FLOW.ARCHIVE.GET",
        &["id"],
        Grammar::General(specs::ARCHIVE_GET),
    ),
    form(
        "FLOW.ARCHIVE.LIST",
        &["type"],
        Grammar::General(specs::ARCHIVE_LIST),
    ),
    form(
        "FLOW.ARCHIVE.RESTORE",
        &["id"],
        Grammar::General(specs::ARCHIVE_RESTORE),
    ),
    form(
        "FLOW.ARCHIVE.ERASE",
        &["id"],
        Grammar::General(specs::ARCHIVE_ERASE),
    ),
    form(
        "FLOW.RETENTION_CLEANUP",
        &[],
        Grammar::General(specs::RETENTION_CLEANUP),
    ),
];

/// A claim's repeated `STATE`, which Elixir reads as one more state each
/// (`Keyword.get_values(opts, :state)`, audit gap G55): several become the
/// typed `states` list.
fn claim_states(options: &mut Options) {
    let states: Vec<Term> = options
        .0
        .iter()
        .filter(|(key, _)| key.as_slice() == b"state")
        .map(|(_, value)| value.clone())
        .collect();
    if states.len() > 1 {
        options.0.retain(|(key, _)| key.as_slice() != b"state");
        options.push("states", Term::List(states));
    }
}

/// Reads one FLOW text command.
///
/// # Errors
/// The Elixir server's refusal for an unknown command, a wrong argument
/// count, an invalid option, or the typed command's own refusal.
pub fn parse(name: &[u8], args: &[Term]) -> Result<Parsed, FlowError> {
    parse_with_clock(name, args, true)
}

/// [`parse`], keeping the client's `NOW` only when `client_clock` is set
/// (ADR-015).
///
/// # Errors
/// As [`parse`].
pub fn parse_with_clock(
    name: &[u8],
    args: &[Term],
    client_clock: bool,
) -> Result<Parsed, FlowError> {
    let name = String::from_utf8_lossy(name).to_ascii_uppercase();
    // Every command reads the same words, as Elixir makes each argument
    // text before it reads any.
    let args: Vec<Term> = args.iter().map(word).collect();
    if batch::is_batch(&name) {
        let mut map = batch::parse(&name, &args)?;
        if !client_clock {
            super::strip_client_time(&mut map);
        }
        return super::parse(&name, &map).map(Parsed::Command);
    }
    if name == "FLOW.QUERY" {
        return super::query::parse_text(&args)
            .map(|query| Parsed::Command(FlowCommand::Query(Box::new(query))));
    }
    if name == "FLOW.QUERY.INDEXES" {
        return super::query::indexes::parse(&args)
            .map(|request| Parsed::Command(FlowCommand::QueryIndexes(request)));
    }
    // Elixir answers an unknown command as a bad request (audit gap G72).
    let Some(form) = FORMS.iter().find(|form| form.name == name) else {
        return Err(FlowError::BadRequest(format!(
            "ERR unknown command '{}', with args beginning with: ",
            name.to_ascii_lowercase()
        )));
    };
    let (positional, rest) = args
        .split_at_checked(form.positional.len())
        .ok_or_else(|| arity(&name))?;
    let mut options = match form.grammar {
        Grammar::General(spec) => general(rest, spec)?,
        Grammar::Read(spec) => read(rest, spec)?,
        Grammar::Partitions(spec) => partitions(rest, spec)?,
        Grammar::Signal => signal(rest)?,
        Grammar::Retry => nest_retry(general(rest, specs::RETRY)?),
        Grammar::Policy => policy::options(rest)?,
    };
    if matches!(form.name, "FLOW.CLAIM_DUE" | "FLOW.RECLAIM") {
        claim_states(&mut options);
    }
    let named: Vec<(&str, &Term)> = form.positional.iter().copied().zip(positional).collect();
    let mut map = with(&named, options);
    if !client_clock {
        super::strip_client_time(&mut map);
    }
    match form.name {
        "FLOW.CLAIM_DUE" | "FLOW.RECLAIM" => {
            claim::parse(form.name, &map)?;
            Ok(Parsed::Claim(form.name, map))
        }
        typed => super::parse(typed, &map).map(Parsed::Command),
    }
}
