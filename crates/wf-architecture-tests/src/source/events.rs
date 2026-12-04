//! ADR-031: `tracing`'s event macros, the one audit-gated macro family in
//! runtime source besides `vec`, `format`, `write` and `matches`. Only
//! `tracing::trace!` through `tracing::error!`, named in full, pass; their
//! settings, fields and format arguments are parsed so every expression in
//! them is inspected as any other.

use syn::parse::{Parse, ParseStream};
use syn::{Expr, Ident, Token};

/// The event macros, by name.
const EVENTS: [&str; 5] = ["trace", "debug", "info", "warn", "error"];

/// Whether `path` names one of `tracing`'s event macros in full.
pub(super) fn is_event(path: &syn::Path) -> bool {
    let mut segments = path.segments.iter();
    matches!(
        (segments.next(), segments.next(), segments.next()),
        (Some(crate_name), Some(event), None)
            if path.leading_colon.is_none()
                && crate_name.ident == "tracing"
                && EVENTS.contains(&event.ident.to_string().as_str())
    )
}

/// The expressions an event's arguments hold: `target:`, `parent:` and
/// `name:` settings, fields (`name = value`, `name`, either with `?` or
/// `%`), and the format string and its arguments.
pub(super) struct EventArguments(pub(super) Vec<Expr>);

impl Parse for EventArguments {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut expressions = Vec::new();
        while !input.is_empty() {
            if input.peek(Ident) && input.peek2(Token![:]) && !input.peek2(Token![::]) {
                input.parse::<Ident>()?;
                input.parse::<Token![:]>()?;
            } else if field(input) {
                field_name(input)?;
                input.parse::<Token![=]>()?;
            }
            if input.peek(Token![?]) {
                input.parse::<Token![?]>()?;
            } else if input.peek(Token![%]) {
                input.parse::<Token![%]>()?;
            }
            expressions.push(input.parse()?);
            if input.is_empty() {
                break;
            }
            input.parse::<Token![,]>()?;
        }
        Ok(Self(expressions))
    }
}

/// A field's name: `name` or `a.b`.
fn field_name(input: ParseStream<'_>) -> syn::Result<()> {
    input.parse::<Ident>()?;
    while input.peek(Token![.]) {
        input.parse::<Token![.]>()?;
        input.parse::<Ident>()?;
    }
    Ok(())
}

/// Whether a field's name and `=` come next: `name =` or `a.b =`, not `==`.
fn field(input: ParseStream<'_>) -> bool {
    let fork = input.fork();
    if fork.parse::<Ident>().is_err() {
        return false;
    }
    while fork.peek(Token![.]) {
        if fork.parse::<Token![.]>().is_err() || fork.parse::<Ident>().is_err() {
            return false;
        }
    }
    fork.peek(Token![=]) && !fork.peek(Token![==])
}
