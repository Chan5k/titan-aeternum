//! Lexical and syntax analysis; identifiers are normalized on the way in.
//! No backtracking: a token is consumed at most once. Limit both recursive
//! nesting and left-associative tree length before accepting an expression.
use super::*;

#[derive(Clone, Debug)]
enum Token {
    Word(String),
    Quoted(String),
    Value(V),
    MinMagnitude,
    Param(usize),
    Symbol(String),
}

fn lex(text: &str) -> R<Vec<Token>> {
    use Token::*;
    if text.len() > 8 * 1024 * 1024 {
        return Err("SQL text exceeds 8 MiB".into());
    }
    let mut tokens = Vec::new();
    let mut s = text.chars().peekable();
    let mut question = 0;
    let mut explicit = false;
    while let Some(c) = s.next() {
        if c.is_whitespace() {
            continue;
        }
        if tokens.len() >= 1_000_000 {
            return Err("too many SQL tokens".into());
        }
        let t = match c {
            '-' if s.next_if_eq(&'-').is_some() => {
                for d in s.by_ref() {
                    if d == '\n' {
                        break;
                    }
                }
                continue;
            }
            '/' if s.next_if_eq(&'*').is_some() => {
                loop {
                    match s.next() {
                        None => return Err("unterminated comment".into()),
                        Some('*') if s.next_if_eq(&'/').is_some() => break,
                        _ => (),
                    }
                }
                continue;
            }
            '\'' | '"' => {
                let mut out = String::new();
                loop {
                    let d = s.next().ok_or("unterminated quote")?;
                    if d == c && s.next_if_eq(&c).is_none() {
                        break;
                    }
                    out.push(d);
                }
                if c == '\'' {
                    Value(V::String(out))
                } else {
                    Quoted(out)
                }
            }
            '?' => {
                question += 1;
                Param(question - 1)
            }
            '$' => {
                let n: String = std::iter::from_fn(|| s.next_if(char::is_ascii_digit)).collect();
                explicit = true;
                Param(
                    n.parse::<usize>()
                        .ok()
                        .and_then(|i| i.checked_sub(1))
                        .ok_or("expected $1 or higher")?,
                )
            }
            '0'..='9' => {
                let mut lit = c.to_string();
                while let Some(d) = s.next_if(char::is_ascii_digit) {
                    lit.push(d)
                }
                if s.next_if_eq(&'.').is_some() {
                    lit.push('.');
                    while let Some(d) = s.next_if(char::is_ascii_digit) {
                        lit.push(d)
                    }
                }
                if s.next_if(|x| matches!(x, 'e' | 'E')).is_some() {
                    lit.push('e');
                    if let Some(sign) = s.next_if(|x| matches!(x, '+' | '-')) {
                        lit.push(sign)
                    }
                    while let Some(d) = s.next_if(char::is_ascii_digit) {
                        lit.push(d)
                    }
                }
                if !lit.contains(['.', 'e']) {
                    match lit.parse::<u64>() {
                        Ok(n) if n <= i64::MAX as u64 => Value(V::from(n as i64)),
                        // Only the unary '-' and negative DEFAULT productions
                        // may consume this otherwise-unrepresentable magnitude.
                        Ok(n) if n == 1u64 << 63 => MinMagnitude,
                        _ => return Err("integer literal out of range".into()),
                    }
                } else {
                    Value(real(lit.parse().map_err(|_| "invalid numeric literal")?)?)
                }
            }
            _ if c == '_' || c.is_alphabetic() => {
                let mut name = c.to_string();
                while let Some(d) = s.next_if(|x| *x == '_' || x.is_alphanumeric()) {
                    name.push(d)
                }
                Word(name.to_ascii_lowercase())
            }
            _ if "();.,*/+-=<>!%".contains(c) => {
                let mut op = c.to_string();
                if "<>!".contains(c) && s.next_if_eq(&'=').is_some() {
                    op.push('=')
                } else if c == '<' && s.next_if_eq(&'>').is_some() {
                    op.push('>')
                }
                Symbol(op)
            }
            _ => return Err(format!("invalid character at token {}", tokens.len() + 1)),
        };
        tokens.push(t)
    }
    if explicit && question != 0 {
        return Err("do not mix numbered and positional parameters".into());
    }
    Ok(tokens)
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Expr {
    Col(Option<String>, String),
    Slot(usize),
    Star(Option<String>),
    Lit(V),
    Param(usize),
    Op(String, Vec<Expr>),
    Agg(String, Box<Expr>),
    Sub(Box<Query>),
    In(Box<Expr>, Box<Query>),
    Set(Box<Expr>, Vec<V>),
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Source {
    Table(String),
    Derived(Box<Query>),
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct From {
    pub source: Source,
    pub alias: String,
    pub on: Option<Expr>,
    pub left: bool,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Query {
    pub ctes: Vec<(String, Query)>,
    pub distinct: bool,
    pub fields: Vec<(Expr, Option<String>)>,
    pub from: Vec<From>,
    pub filter: Option<Expr>,
    pub group: Vec<Expr>,
    pub having: Option<Expr>,
    pub order: Vec<(Expr, bool)>,
    pub limit: Option<Expr>,
    pub offset: Option<Expr>,
}

#[derive(Debug)]
pub(super) enum Stmt {
    Read(Box<Query>, Mode),
    Create(String, Vec<Column>, bool),
    Drop(String, bool),
    Add(String, Column),
    Remove(String, String),
    Insert(String, Vec<String>, Vec<Vec<Expr>>),
    Update(String, Vec<(String, Expr)>, Option<Expr>),
    Delete(String, Option<Expr>),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Mode {
    Run,
    Explain,
    Analyze,
}

pub(super) fn parse(text: &str) -> R<Stmt> {
    let mut p = Parser {
        items: lex(text)?,
        i: 0,
        nesting: 0,
        count: 0,
    };
    let stmt = p.statement()?;
    p.take(";");
    if p.peek().is_some() {
        return Err(format!(
            "unexpected token {} (submit one statement)",
            p.i + 1
        ));
    }
    Ok(stmt)
}

struct Parser {
    items: Vec<Token>,
    i: usize,
    nesting: u32,
    count: u32,
}
impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.items.get(self.i)
    }
    fn word(&self) -> &str {
        match self.peek() {
            Some(Token::Word(s) | Token::Symbol(s)) => s,
            _ => "",
        }
    }
    fn take(&mut self, s: &str) -> bool {
        if self.word() == s {
            self.i += 1;
            true
        } else {
            false
        }
    }
    fn need(&mut self, s: &str) -> R<()> {
        if self.take(s) {
            Ok(())
        } else {
            Err(format!("expected {s} at token {}", self.i + 1))
        }
    }
    fn id(&mut self) -> R<String> {
        match self.peek() {
            Some(Token::Word(v) | Token::Quoted(v)) if !v.is_empty() && v.len() <= 256 => {
                let name = v.clone();
                self.i += 1;
                Ok(name)
            }
            _ => Err(format!("expected identifier at token {}", self.i + 1)),
        }
    }
    fn alias(&mut self) -> R<Option<String>> {
        let explicit = self.take("as");
        let implicit = matches!(self.peek(), Some(Token::Quoted(_) | Token::Word(_)))
            && !matches!(
                self.word(),
                "from"
                    | "where"
                    | "join"
                    | "inner"
                    | "left"
                    | "right"
                    | "full"
                    | "on"
                    | "group"
                    | "having"
                    | "order"
                    | "limit"
                    | "offset"
                    | "union"
                    | "cross"
                    | "outer"
                    | "returning"
                    | "for"
            );
        if explicit || implicit {
            Ok(Some(self.id()?))
        } else {
            Ok(None)
        }
    }
    fn parenthesized_id(&mut self) -> R<String> {
        self.need("(")?;
        let c = self.id()?;
        self.need(")")?;
        Ok(c)
    }
    #[cfg(feature = "convergence-uuid-composite-fk-lab")]
    fn key_ids(&mut self) -> R<(String, Option<String>)> {
        self.need("(")?;
        let first = self.id()?;
        let second = if self.take(",") { Some(self.id()?) } else { None };
        self.need(")")?;
        Ok((first, second))
    }

    #[cfg(feature = "convergence-uuid-composite-fk-lab")]
    fn pair_reference(&mut self, child_second: String) -> R<Reference> {
        let parent = self.id()?;
        let (first, second) = self.key_ids()?;
        let second = second.ok_or("composite reference requires exactly two target columns")?;
        if self.take("match") {
            self.need("simple")?;
        }
        let target = fk_composite::Target {child_second, parent, columns: [first, second]};
        #[cfg(not(feature = "convergence-uuid-composite-cascade-lab"))]
        if self.take("on") {
            if !self.take("delete") || !self.take("no") || !self.take("action") {
                return Err("composite UUID FK supports only immediate ON DELETE NO ACTION".into());
            }
        }
        #[cfg(feature = "convergence-uuid-composite-cascade-lab")]
        {
            let (mut seen_delete, mut seen_update, mut cascade) = (false, false, false);
            while self.take("on") {
                if self.take("delete") {
                    if seen_delete { return Err("duplicate composite UUID ON DELETE clause".into()); }
                    seen_delete = true;
                    if self.take("cascade") {
                        cascade = true;
                    } else {
                        self.need("no")?;
                        self.need("action")?;
                    }
                } else if self.take("update") {
                    if seen_update { return Err("duplicate composite UUID ON UPDATE clause".into()); }
                    seen_update = true;
                    self.need("no")?;
                    self.need("action")?;
                } else {
                    return Err("composite UUID FK requires at most one ON DELETE and ON UPDATE clause".into());
                }
            }
            if cascade {
                return Ok(Reference::PairCascade { uuid_pair_cascade: target });
            }
        }
        Ok(Reference::PairNoAction { uuid_pair_no_action: target })
    }

    fn reference(&mut self) -> R<Reference> {
        let parent = self.id()?;
        let key = self.parenthesized_id()?;
        #[cfg(feature = "convergence-typed-sql-lab")]
        if self.take("on") {
            self.need("delete")?;
            self.need("cascade")?;
            return Ok(Reference::Cascade { cascade: (parent, key) });
        }
        Ok(Reference::NoAction(parent, key))
    }
    fn column(&mut self) -> R<Column> {
        let name = self.id()?;
        let kind = match self.id()?.as_str() {
            "int" | "integer" | "bigint" | "smallint" | "int64" => Kind::Integer,
            #[cfg(feature = "convergence-typed-sql-lab")]
            "numeric" if self.take("(") => {
                for (i, n) in [38, 12].into_iter().enumerate() {
                    if i != 0 { self.need(",")?; }
                    if !matches!(self.peek(), Some(Token::Value(v)) if v.as_i64() == Some(n)) {
                        return Err("only NUMERIC(38,12) is supported by the exact decimal lab".into());
                    }
                    self.i += 1;
                }
                self.need(")")?;
                Kind::Numeric38x12
            }
            "real" | "float" | "numeric" | "decimal" => Kind::Real,
            "double" => {
                self.take("precision");
                Kind::Real
            }
            "text" | "string" | "varchar" | "char" => Kind::Text,
            "boolean" | "bool" => Kind::Boolean,
            #[cfg(feature = "convergence-typed-sql-lab")]
            "uuid" => Kind::Uuid,
            other => return Err(format!("unsupported type {other}")),
        };
        if self.take("(") {
            // Type parameters are not silently ignored.
            return Err("type parameters unsupported; use TEXT or integer minor units".into());
        }
        let mut col = Column {
            name,
            kind,
            primary: false,
            unique: false,
            nullable: true,
            reference: None,
            default: V::Null,
        };
        loop {
            if self.take("primary") {
                self.need("key")?;
                col.primary = true
            } else if self.take("not") {
                self.need("null")?;
                col.nullable = false
            } else if self.take("null") {
                col.nullable = true
            } else if self.take("unique") {
                col.unique = true
            } else if self.take("references") {
                #[cfg(feature = "convergence-typed-sql-lab")]
                if col.reference.is_some() {
                    return Err("multiple references on one column are not supported".into());
                }
                col.reference = Some(self.reference()?)
            } else if self.take("default") {
                if kind == Kind::Numeric38x12 { return Err("explicit defaults unsupported on exact decimal lab columns".into()); }
                let neg = self.take("-");
                if neg && matches!(self.peek(), Some(Token::MinMagnitude)) {
                    self.i += 1;
                    col.default = V::from(i64::MIN);
                    continue;
                }
                let v = match self.peek() {
                    Some(Token::Value(v)) => v.clone(),
                    _ => match self.word() {
                        "true" => V::Bool(true),
                        "false" => V::Bool(false),
                        "null" => V::Null,
                        _ => return Err("literal DEFAULT required".into()),
                    },
                };
                self.i += 1;
                col.default = if neg { arith("-", &V::from(0), &v)? } else { v }
            } else {
                break;
            }
        }
        Ok(col)
    }
    fn statement(&mut self) -> R<Stmt> {
        use Stmt::*;
        if self.take("create") {
            self.need("table")?;
            let conditional = self.take("if");
            if conditional {
                self.need("not")?;
                self.need("exists")?
            }
            let table = self.id()?;
            self.need("(")?;
            let mut cols = Vec::new();
            let mut constraints = Vec::new();
            loop {
                if self.take("constraint") {
                    self.id()?;
                }
                if self.take("primary") {
                    self.need("key")?;
                    constraints.push((self.parenthesized_id()?, true, None))
                } else if self.take("unique") {
                    #[cfg(feature = "convergence-uuid-composite-fk-lab")]
                    {
                        let (key, second) = self.key_ids()?;
                        constraints.push((key, false, second.map(|uuid_pair_key| Reference::PairKey {uuid_pair_key})));
                    }
                    #[cfg(not(feature = "convergence-uuid-composite-fk-lab"))]
                    constraints.push((self.parenthesized_id()?, false, None));
                } else if self.take("foreign") {
                    self.need("key")?;
                    #[cfg(feature = "convergence-uuid-composite-fk-lab")]
                    let (key, second) = self.key_ids()?;
                    #[cfg(not(feature = "convergence-uuid-composite-fk-lab"))]
                    let key = self.parenthesized_id()?;
                    self.need("references")?;
                    #[cfg(feature = "convergence-uuid-composite-fk-lab")]
                    let reference = match second {
                        Some(second) => self.pair_reference(second)?,
                        None => self.reference()?,
                    };
                    #[cfg(not(feature = "convergence-uuid-composite-fk-lab"))]
                    let reference = self.reference()?;
                    constraints.push((key, false, Some(reference)));
                } else {
                    cols.push(self.column()?)
                }
                if !self.take(",") {
                    break;
                }
            }
            self.need(")")?;
            for (name, pk, fk) in constraints {
                let col = cols
                    .iter_mut()
                    .find(|c| c.name == name)
                    .ok_or("unknown constraint column")?;
                if pk {
                    col.primary = true
                } else if fk.is_some() {
                    #[cfg(feature = "convergence-typed-sql-lab")]
                    if col.reference.is_some() {
                        return Err("multiple references on one column are not supported".into());
                    }
                    col.reference = fk
                } else {
                    col.unique = true
                }
            }
            Ok(Create(table, cols, conditional))
        } else if self.take("drop") {
            self.need("table")?;
            let conditional = self.take("if");
            if conditional {
                self.need("exists")?
            }
            Ok(Drop(self.id()?, conditional))
        } else if self.take("alter") {
            self.need("table")?;
            let table = self.id()?;
            if self.take("add") {
                self.take("column");
                let col = self.column()?;
                #[cfg(feature = "convergence-typed-sql-lab")]
                if col.reference.as_ref().is_some_and(Reference::cascades) {
                    return Err("FK lab ON DELETE CASCADE is supported at CREATE TABLE only".into());
                }
                Ok(Add(table, col))
            } else {
                self.need("drop")?;
                self.take("column");
                Ok(Remove(table, self.id()?))
            }
        } else if self.take("insert") {
            self.need("into")?;
            let table = self.id()?;
            let mut fields = Vec::new();
            if self.take("(") {
                loop {
                    fields.push(self.id()?);
                    if !self.take(",") {
                        break;
                    }
                }
                self.need(")")?
            }
            self.need("values")?;
            let mut rows = Vec::new();
            loop {
                self.need("(")?;
                rows.push(self.exprs()?);
                self.need(")")?;
                if !self.take(",") {
                    break;
                }
            }
            Ok(Insert(table, fields, rows))
        } else if self.take("update") {
            let table = self.id()?;
            self.need("set")?;
            let mut fields = Vec::new();
            loop {
                let key = self.id()?;
                self.need("=")?;
                fields.push((key, self.expr()?));
                if !self.take(",") {
                    break;
                }
            }
            Ok(Update(table, fields, self.optional("where")?))
        } else if self.take("delete") {
            self.need("from")?;
            Ok(Delete(self.id()?, self.optional("where")?))
        } else {
            let mode = if self.take("explain") {
                if self.take("analyze") {
                    Mode::Analyze
                } else {
                    Mode::Explain
                }
            } else {
                Mode::Run
            };
            Ok(Read(Box::new(self.query()?), mode))
        }
    }
    fn query(&mut self) -> R<Query> {
        self.nesting += 1;
        if self.nesting > 16 {
            return Err("too many nested queries".into());
        }
        let mut q = Query::default();
        if self.take("with") {
            loop {
                let name = self.id()?;
                self.need("as")?;
                self.need("(")?;
                q.ctes.push((name, self.query()?));
                self.need(")")?;
                if !self.take(",") {
                    break;
                }
            }
        }
        self.need("select")?;
        q.distinct = self.take("distinct");
        loop {
            q.fields.push((self.expr()?, self.alias()?));
            if !self.take(",") {
                break;
            }
        }
        if self.take("from") {
            loop {
                let first = q.from.is_empty();
                let left = !first && self.take("left");
                if !first {
                    if left {
                        self.take("outer");
                    } else {
                        self.take("inner");
                    }
                    self.need("join")?;
                }
                let (source, alias) = if self.take("(") {
                    let inner = self.query()?;
                    self.need(")")?;
                    (
                        Source::Derived(Box::new(inner)),
                        self.alias()?.ok_or("derived table needs alias")?,
                    )
                } else {
                    let t = self.id()?;
                    let a = self.alias()?.unwrap_or_else(|| t.clone());
                    (Source::Table(t), a)
                };
                let on = if first {
                    None
                } else {
                    self.need("on")?;
                    Some(self.expr()?)
                };
                q.from.push(From {
                    source,
                    alias,
                    on,
                    left,
                });
                if !matches!(self.word(), "left" | "inner" | "join") {
                    break;
                }
            }
        }
        q.filter = self.optional("where")?;
        if self.take("group") {
            self.need("by")?;
            q.group = self.exprs()?
        }
        q.having = self.optional("having")?;
        if self.take("order") {
            self.need("by")?;
            loop {
                let key = self.expr()?;
                let rev = self.take("desc");
                if !rev {
                    self.take("asc");
                }
                q.order.push((key, rev));
                if !self.take(",") {
                    break;
                }
            }
        }
        q.limit = self.optional("limit")?;
        q.offset = self.optional("offset")?;
        self.nesting -= 1;
        Ok(q)
    }
    fn optional(&mut self, k: &str) -> R<Option<Expr>> {
        if self.take(k) {
            Ok(Some(self.expr()?))
        } else {
            Ok(None)
        }
    }
    fn exprs(&mut self) -> R<Vec<Expr>> {
        let mut terms = Vec::new();
        loop {
            terms.push(self.expr()?);
            if !self.take(",") {
                break;
            }
        }
        Ok(terms)
    }
    fn expr(&mut self) -> R<Expr> {
        let prev = self.count;
        self.count = 0;
        let result = self.pratt(0);
        self.count = prev;
        result
    }
    fn pratt(&mut self, min: u8) -> R<Expr> {
        self.nesting += 1;
        self.count += 1;
        if self.nesting > 28 || self.count > 80 {
            return Err("expression complexity exceeds limit".into());
        }
        let mut lhs = self.atom()?;
        loop {
            let prec = match self.word() {
                "or" => 1,
                "and" => 2,
                "=" | "<>" | "!=" | "<" | ">" | "<=" | ">=" | "is" | "in" | "not" => 3,
                "+" | "-" => 4,
                "*" | "/" | "%" => 5,
                _ => break,
            };
            if prec < min {
                break;
            }
            self.count += 1;
            if self.count > 80 {
                return Err("expression complexity exceeds limit".into());
            }
            if self.take("is") {
                let not = self.take("not");
                self.need("null")?;
                lhs = Expr::Op(if not { "notnull" } else { "isnull" }.into(), vec![lhs])
            } else if matches!(self.word(), "not" | "in") {
                let not = self.take("not");
                self.need("in")?;
                self.need("(")?;
                if matches!(self.word(), "with" | "select") {
                    lhs = Expr::In(Box::new(lhs), Box::new(self.query()?))
                } else {
                    let mut items = vec![lhs];
                    items.extend(self.exprs()?);
                    lhs = Expr::Op("in".into(), items)
                }
                self.need(")")?;
                if not {
                    lhs = Expr::Op("not".into(), vec![lhs])
                }
            } else {
                let op = self.word().to_owned();
                self.i += 1;
                lhs = Expr::Op(op, vec![lhs, self.pratt(prec + 1)?])
            }
        }
        self.nesting -= 1;
        Ok(lhs)
    }
    fn atom(&mut self) -> R<Expr> {
        use Expr::*;
        if self.take("(") {
            let e = if matches!(self.word(), "select" | "with") {
                Sub(Box::new(self.query()?))
            } else {
                self.pratt(0)?
            };
            self.need(")")?;
            return Ok(e);
        }
        if self.take("-") {
            if matches!(self.peek(), Some(Token::MinMagnitude)) {
                self.i += 1;
                return Ok(Lit(V::from(i64::MIN)));
            }
            let arg = self.pratt(6)?;
            if let Lit(v) = &arg {
                if let Some(i) = v.as_i64().and_then(i64::checked_neg) {
                    return Ok(Lit(V::from(i)));
                }
            }
            return Ok(Op("-".into(), vec![Lit(0.into()), arg]));
        }
        if matches!(self.peek(), Some(Token::MinMagnitude)) {
            return Err("integer literal out of range".into());
        }
        if self.take("+") {
            return self.pratt(6);
        }
        if self.take("not") {
            return Ok(Op("not".into(), vec![self.pratt(3)?]));
        }
        if self.take("*") {
            return Ok(Star(None));
        }
        if self.take("null") {
            return Ok(Lit(V::Null));
        }
        if self.take("true") {
            return Ok(Lit(V::Bool(true)));
        }
        if self.take("false") {
            return Ok(Lit(V::Bool(false)));
        }
        match self.peek().cloned() {
            Some(Token::Value(v)) => {
                self.i += 1;
                Ok(Lit(v))
            }
            Some(Token::Param(n)) => {
                self.i += 1;
                Ok(Param(n))
            }
            _ => {
                let name = self.id()?;
                if self.take("(") {
                    #[cfg(feature = "convergence-typed-sql-lab")]
                    if name == "decimal" {
                        let arg = self.pratt(0)?;
                        self.need(")")?;
                        return Ok(Op(decimal::CONSTRUCTOR.into(), vec![arg]));
                    }
                    if !matches!(name.as_str(), "sum" | "count" | "min" | "max" | "avg") {
                        return Err(format!("unknown function {name}"));
                    }
                    let arg = self.pratt(0)?;
                    self.need(")")?;
                    Ok(Agg(name, Box::new(arg)))
                } else if self.take(".") {
                    if self.take("*") {
                        Ok(Star(Some(name)))
                    } else {
                        Ok(Col(Some(name), self.id()?))
                    }
                } else {
                    Ok(Col(None, name))
                }
            }
        }
    }
}
