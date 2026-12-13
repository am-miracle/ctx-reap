use super::SourceLanguage;

pub struct Fixture {
    pub path: &'static str,
    pub language: SourceLanguage,
    pub source: &'static str,
    pub elided: &'static [(usize, usize)],
    pub kept: &'static [&'static str],
    pub dropped: &'static [&'static str],
    pub break_with: (&'static str, &'static str),
}

impl Fixture {
    pub fn broken(&self) -> String {
        let (from, to) = self.break_with;
        assert!(self.source.contains(from), "{} has no {from:?}", self.path);
        self.source.replacen(from, to, 1)
    }

    /// the fixture followed by one long function, so its outline outweighs a receipt header
    pub fn padded(&self) -> String {
        let (head, line, tail) = match self.language {
            SourceLanguage::Rust => ("\nfn padding() {\n", "    let _ = 0;\n", "}\n"),
            SourceLanguage::Python => ("\n\ndef padding():\n", "    pass\n", ""),
            _ => ("\nfunction padding() {\n", "  void 0;\n", "}\n"),
        };
        format!("{}{head}{}{tail}", self.source, line.repeat(200))
    }
}

pub fn crlf(source: &str) -> String {
    source.replace('\n', "\r\n")
}

pub const FIXTURES: [Fixture; 4] = [
    Fixture {
        path: "src/geometry.rs",
        language: SourceLanguage::Rust,
        source: r#"//! Geometry helpers: größe und Fläche.
use std::fmt::{self, Display};

/// A named shape — 名前付き.
#[derive(Debug, Clone, PartialEq)]
pub struct Shape<'a> {
    pub name: &'a str,
    pub sides: u32,
}

impl Display for Shape<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = format!("{} ✓", self.name);
        write!(f, "{label}")
    }
}

/// Größe eines Polygons.
pub fn größe(shape: &Shape) -> u32 {
    fn twice(n: u32) -> u32 {
        n * 2
    }
    let émoji = "🦀";
    twice(shape.sides) + émoji.len() as u32
}

pub mod nested {
    /// Inner docs.
    pub trait Area {
        fn area(&self) -> f64;
        fn doubled(&self) -> f64 {
            let a = self.area();
            a * 2.0
        }
    }

    #[cfg(test)]
    mod tests {
        #[test]
        fn works() {
            let closure = |x: u32| {
                x + 1
            };
            assert_eq!(closure(1), 2);
        }
    }
}

pub const fn one() -> u32 { 1 }
"#,
        elided: &[(12, 15), (19, 25), (31, 34), (40, 45)],
        kept: &[
            "//! Geometry helpers: größe und Fläche.\nuse std::fmt::{self, Display};",
            "/// A named shape — 名前付き.\n#[derive(Debug, Clone, PartialEq)]\npub struct Shape<'a> {\n    pub name: &'a str,",
            "impl Display for Shape<'_> {\n    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { /* … lines 12-15 */ }\n}",
            "/// Größe eines Polygons.\npub fn größe(shape: &Shape) -> u32 { /* … lines 19-25 */ }",
            "pub mod nested {\n    /// Inner docs.\n    pub trait Area {\n        fn area(&self) -> f64;\n        fn doubled(&self) -> f64 { /* … lines 31-34 */ }",
            "    #[cfg(test)]\n    mod tests {\n        #[test]\n        fn works() { /* … lines 40-45 */ }",
            "pub const fn one() -> u32 { 1 }",
        ],
        dropped: &["twice", "émoji", "closure", "a * 2.0", "✓"],
        break_with: (
            "pub fn größe(shape: &Shape) -> u32 {",
            "pub fn größe(shape: &Shape) -> u32",
        ),
    },
    Fixture {
        path: "app/outer.py",
        language: SourceLanguage::Python,
        source: r#""""Ünïcode module: 你好."""
from __future__ import annotations
import asyncio


class Outer:
    """Outer docs."""

    class Inner:
        """Inner docs."""

        def method(self) -> str:
            value = "ß"
            return value * 2

    @property
    def name(self) -> str:
        """The name."""
        return "outer"

    @staticmethod
    def build(n: int) -> list[int]:
        def square(x):
            return x * x
        return [square(i) for i in range(n)]


async def grüße(名前: str) -> str:
    await asyncio.sleep(0)
    return f"hallo {名前}"


def one(): return 1
"#,
        elided: &[(13, 14), (23, 25), (29, 30)],
        kept: &[
            "\"\"\"Ünïcode module: 你好.\"\"\"\nfrom __future__ import annotations\nimport asyncio",
            "class Outer:\n    \"\"\"Outer docs.\"\"\"\n\n    class Inner:\n        \"\"\"Inner docs.\"\"\"\n\n        def method(self) -> str:\n            ...  # lines 13-14\n",
            "    @property\n    def name(self) -> str:\n        \"\"\"The name.\"\"\"\n        return \"outer\"",
            "    @staticmethod\n    def build(n: int) -> list[int]:\n        ...  # lines 23-25\n",
            "async def grüße(名前: str) -> str:\n    ...  # lines 29-30\n",
            "def one(): return 1",
        ],
        dropped: &["\"ß\"", "square", "asyncio.sleep", "hallo"],
        break_with: (
            "def build(n: int) -> list[int]:",
            "def build(n: int) -> list[int]",
        ),
    },
    Fixture {
        path: "web/order.ts",
        language: SourceLanguage::TypeScript,
        source: r#"import type { Café } from "./menu";

/** Ünïcode docs: 菜单. */
export namespace Menu {
  export function price(item: Café): number {
    const base = item.price;
    return base * 1.2;
  }
}

@sealed
export class Order {
  private items: Café[] = [];

  get total(): number {
    return this.items.reduce((sum, item) => {
      return sum + item.price;
    }, 0);
  }

  @log
  add(item: Café): void {
    this.items.push(item);
  }
}

export function makeHandlers() {
  class Local {
    run() {
      return "é";
    }
  }
  return { local: new Local() };
}

export const handlers = {
  greet(name: string): string {
    return `grüß ${name}`;
  },
};

const one = (): number => { return 1; };
"#,
        elided: &[(5, 8), (15, 19), (22, 24), (27, 34), (37, 39)],
        kept: &[
            "import type { Café } from \"./menu\";",
            "/** Ünïcode docs: 菜单. */\nexport namespace Menu {\n  export function price(item: Café): number { /* … lines 5-8 */ }\n}",
            "@sealed\nexport class Order {\n  private items: Café[] = [];",
            "  get total(): number { /* … lines 15-19 */ }",
            "  @log\n  add(item: Café): void { /* … lines 22-24 */ }",
            "export function makeHandlers() { /* … lines 27-34 */ }",
            "export const handlers = {\n  greet(name: string): string { /* … lines 37-39 */ },\n};",
            "const one = (): number => { return 1; };",
        ],
        dropped: &["reduce", "Local", "grüß", "base * 1.2"],
        break_with: ("  add(item: Café): void {", "  add(item: Café: void {"),
    },
    Fixture {
        path: "web/counter.tsx",
        language: SourceLanguage::Tsx,
        source: r#"import { useState } from "react";

/** A counter — zähler. */
export function Counter({ start }: { start: number }) {
  const [count, setCount] = useState(start);
  const increment = () => {
    setCount(count + 1);
  };
  return <button onClick={increment}>Zähler: {count}</button>;
}
"#,
        elided: &[(4, 10)],
        kept: &[
            "import { useState } from \"react\";",
            "/** A counter — zähler. */\nexport function Counter({ start }: { start: number }) { /* … lines 4-10 */ }",
        ],
        dropped: &["increment", "Zähler"],
        break_with: ("Zähler: {count}</button>", "Zähler: {count}"),
    },
];

struct Marker {
    start: usize,
    end: usize,
    lines: (usize, usize),
}

fn markers(text: &str, language: SourceLanguage) -> Vec<Marker> {
    let (prefix, suffix) = match language {
        SourceLanguage::Python => ("...  # lines ", ""),
        _ => ("{ /* … lines ", " */ }"),
    };
    let number = |text: &str| {
        let digits = text.bytes().take_while(u8::is_ascii_digit).count();
        (text[..digits].parse::<usize>().unwrap(), digits)
    };
    let mut found = Vec::new();
    let mut from = 0;
    while let Some(at) = text[from..].find(prefix) {
        let start = from + at;
        let rest = &text[start + prefix.len()..];
        let (first, first_digits) = number(rest);
        let rest = rest[first_digits..]
            .strip_prefix('-')
            .expect("a line range");
        let (last, last_digits) = number(rest);
        assert!(rest[last_digits..].starts_with(suffix));
        let end = start + prefix.len() + first_digits + 1 + last_digits + suffix.len();
        found.push(Marker {
            start,
            end,
            lines: (first, last),
        });
        from = end;
    }
    found
}

/// every byte outside the markers must match the archive, and each marked elision must
/// start on its first line and end on its last
pub fn assert_maps_back(
    archived: &str,
    outline: &str,
    language: SourceLanguage,
) -> Vec<(usize, usize)> {
    let line_of = |byte: usize| archived[..byte].matches('\n').count() + 1;
    let markers = markers(outline, language);
    let (mut s, mut o) = (0, 0);
    for (index, marker) in markers.iter().enumerate() {
        let (first, last) = marker.lines;
        let kept = &outline[o..marker.start];
        assert!(
            archived[s..].starts_with(kept),
            "text kept before lines {first}-{last} differs from the archive"
        );
        s += kept.len();
        assert_eq!(
            line_of(s),
            first,
            "the elision marked {first}-{last} starts elsewhere"
        );
        let following =
            &outline[marker.end..markers.get(index + 1).map_or(outline.len(), |m| m.start)];
        s = (s + 1..=archived.len())
            .filter(|&p| archived.is_char_boundary(p))
            .take_while(|&p| line_of(p) <= last)
            .find(|&p| line_of(p) == last && archived[p..].starts_with(following))
            .unwrap_or_else(|| {
                panic!("the elision marked {first}-{last} does not end on line {last}")
            });
        o = marker.end;
    }
    assert_eq!(&archived[s..], &outline[o..]);
    markers.iter().map(|marker| marker.lines).collect()
}
