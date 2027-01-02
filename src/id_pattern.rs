//! The pattern ListTransactions filters transactional IDs with. Apache Kafka matches it
//! with RE2J against the whole ID. The `regex` crate reads some syntax differently, so
//! only the parts the two read alike are taken and the rest is refused: a pattern must
//! never select anything other than what Kafka would.

use regex::Regex;
use regex_syntax::ast::{
    self, Ast, ClassPerlKind, ClassSetItem, Flag, Flags, FlagsItemKind, GroupKind, LiteralKind, RepetitionKind,
    RepetitionRange,
};
use std::ops::Range;

/// RE2J's limit on a counted repetition.
const MAX_REPEAT: u32 = 1000;

/// The compiled pattern, or `None` when it is refused.
pub fn compile(pattern: &str) -> Option<Regex> {
    let tree = ast::parse::Parser::new().parse(pattern).ok()?;
    let mut replace = ast::visit(
        &tree,
        Check {
            pattern,
            replace: Vec::new(),
        },
    )
    .ok()?;
    // From the end, so that the places before stay where they were.
    replace.sort_by_key(|(range, _)| std::cmp::Reverse(range.start));
    let mut pattern = pattern.to_string();
    for (range, class) in replace {
        pattern.replace_range(range, class);
    }
    Regex::new(&format!(r"\A(?:{pattern})\z")).ok()
}

/// Refuses what the two read differently, and finds `\d`, `\w` and `\s`, which are ASCII
/// in RE2J and not in the crate.
struct Check<'a> {
    pattern: &'a str,
    replace: Vec<(Range<usize>, &'static str)>,
}

struct Refused;

impl Check<'_> {
    fn perl(&mut self, class: &ast::ClassPerl) {
        let ascii = match (&class.kind, class.negated) {
            (ClassPerlKind::Digit, false) => "[0-9]",
            (ClassPerlKind::Digit, true) => "[^0-9]",
            (ClassPerlKind::Word, false) => "[0-9A-Za-z_]",
            (ClassPerlKind::Word, true) => "[^0-9A-Za-z_]",
            (ClassPerlKind::Space, false) => r"[\t\n\f\r ]",
            (ClassPerlKind::Space, true) => r"[^\t\n\f\r ]",
        };
        self.replace
            .push((class.span.start.offset..class.span.end.offset, ascii));
    }
}

fn literal(literal: &ast::Literal) -> Result<(), Refused> {
    match literal.kind {
        LiteralKind::Verbatim | LiteralKind::Meta | LiteralKind::Superfluous | LiteralKind::Special(_) => Ok(()),
        _ => Err(Refused),
    }
}

fn flags(flags: &Flags) -> Result<(), Refused> {
    let alike = flags.items.iter().all(|item| {
        matches!(
            item.kind,
            FlagsItemKind::Negation
                | FlagsItemKind::Flag(Flag::CaseInsensitive | Flag::MultiLine | Flag::DotMatchesNewLine)
        )
    });
    if alike { Ok(()) } else { Err(Refused) }
}

impl ast::Visitor for Check<'_> {
    type Output = Vec<(Range<usize>, &'static str)>;
    type Err = Refused;

    fn finish(self) -> Result<Self::Output, Refused> {
        Ok(self.replace)
    }

    fn visit_pre(&mut self, tree: &Ast) -> Result<(), Refused> {
        match tree {
            Ast::Empty(_) | Ast::Dot(_) | Ast::Concat(_) | Ast::Alternation(_) => {}
            // At the start of a class the crate reads `-` and `]` as themselves, and RE2J
            // reads "--" and "]-" as the start of a range.
            Ast::ClassBracketed(class) => {
                let class = &self.pattern[class.span.start.offset..class.span.end.offset];
                let body = class.strip_prefix('[').unwrap_or(class);
                let body = body.strip_prefix('^').unwrap_or(body);
                if body.starts_with("--") || body.starts_with("]-") {
                    return Err(Refused);
                }
            }
            Ast::Literal(l) => literal(l)?,
            Ast::Flags(set) => flags(&set.flags)?,
            Ast::ClassPerl(class) => self.perl(class),
            Ast::Assertion(a) => {
                use ast::AssertionKind::{EndLine, EndText, StartLine, StartText};
                if !matches!(a.kind, StartLine | EndLine | StartText | EndText) {
                    return Err(Refused);
                }
            }
            Ast::Group(group) => match &group.kind {
                GroupKind::CaptureIndex(_) => {}
                GroupKind::NonCapturing(f) => flags(f)?,
                GroupKind::CaptureName { name, .. } => {
                    if !name.name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                        return Err(Refused);
                    }
                }
            },
            Ast::Repetition(r) => {
                if matches!(*r.ast, Ast::Repetition(_) | Ast::Flags(_)) {
                    return Err(Refused);
                }
                if let RepetitionKind::Range(range) = &r.op.kind {
                    // RE2J reads a count written any other way as ordinary text.
                    let (max, written) = match *range {
                        RepetitionRange::Exactly(n) => (n, format!("{{{n}}}")),
                        RepetitionRange::AtLeast(n) => (n, format!("{{{n},}}")),
                        RepetitionRange::Bounded(n, m) => (m, format!("{{{n},{m}}}")),
                    };
                    let op = &self.pattern[r.op.span.start.offset..r.op.span.end.offset];
                    if max > MAX_REPEAT || op.strip_suffix('?').unwrap_or(op) != written {
                        return Err(Refused);
                    }
                }
            }
            Ast::ClassUnicode(_) => return Err(Refused),
        }
        Ok(())
    }

    fn visit_class_set_item_pre(&mut self, item: &ClassSetItem) -> Result<(), Refused> {
        match item {
            ClassSetItem::Empty(_) | ClassSetItem::Ascii(_) | ClassSetItem::Union(_) => Ok(()),
            ClassSetItem::Literal(l) => literal(l),
            ClassSetItem::Range(r) => literal(&r.start).and(literal(&r.end)),
            ClassSetItem::Perl(class) => {
                self.perl(class);
                Ok(())
            }
            // RE2J reads a `[` inside a class as itself.
            ClassSetItem::Bracketed(_) | ClassSetItem::Unicode(_) => Err(Refused),
        }
    }

    // `&&`, `--` and `~~` are set operations to the crate and ordinary characters to RE2J.
    fn visit_class_set_binary_op_pre(&mut self, _: &ast::ClassSetBinaryOp) -> Result<(), Refused> {
        Err(Refused)
    }
}
