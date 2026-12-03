// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"bytes"
	"slices"
)

// scanner reads SQL text for the statements that leave state on a session, and
// for those that may clear it. It is what lets a transaction-mode pool keep a
// client on one server connection only while the client needs that.
//
// It is a lexer, not a parser: it knows where comments, string literals,
// quoted identifiers and dollar-quoted bodies begin and end, so that a
// function named inside one never counts, and it looks at the first words of
// each statement and at every function call. It is fed in pieces and keeps
// its place between them, so a query too large to be held whole is still
// read as it passes.
//
// When it cannot tell, it errs towards pinning: a client held on its
// connection needlessly costs a connection; one released with state on it
// hands that state to a stranger.
type scanner struct {
	mode scanMode

	// depth is the nesting of block comments, which PostgreSQL allows.
	depth int

	// escapes says the string being read is an E'' string, in which a
	// backslash escapes the next character; skip says the next character is
	// escaped. quote is a quote character seen inside a string that may be the
	// first of a doubled pair or its end.
	escapes bool
	skip    bool
	quote   bool

	// tag is a dollar quote's tag: the one being read after a '$', or the one
	// whose closing is being looked for. match counts how much of the closing
	// "$tag$" has been seen, from the '$' on; matching says one is under way.
	tag      [maxDollarTag]byte
	tagLen   int
	match    int
	matching bool

	// pending is a '-' or '/' that may begin a comment, held until the next
	// character says whether it does.
	pending byte

	// word is the word being read. Words longer than maxWord keep their first
	// maxWord bytes: no keyword or function this looks for is longer.
	word    [maxWord]byte
	wordLen int

	// head is the first words of the statement; last is what the word before
	// the current one was, as far as it matters. call is a word just ended
	// that a '(' would make a function call.
	head    [maxHeadWords][maxWord]byte
	headLen [maxHeadWords]int
	heads   int
	last    lastWord
	call    [maxWord]byte
	callLen int

	// hold, tempInto and toDefault record what a statement said past its
	// head: WITH HOLD, INTO TEMP, and TO DEFAULT (or = DEFAULT).
	hold      bool
	tempInto  bool
	toDefault bool

	found scanFindings
}

// lastWord is the previous word, where it changes what the next one means.
type lastWord uint8

const (
	lastOther lastWord = iota
	lastWith
	lastInto
	lastTo
)

// scanFindings is what one message's SQL does to its session.
type scanFindings struct {
	// pins is why the client must keep its connection, one reason per kind of
	// state, such as "advisory lock" or "SET search_path".
	pins []string
	// clears says a statement may have removed session state, so the proxy
	// should look whether any is left.
	clears bool
}

type scanMode uint8

const (
	scanCode scanMode = iota
	scanLineComment
	scanBlockComment
	scanString
	scanIdentifier
	scanDollarTag
	scanDollarBody
)

const (
	maxWord      = 64
	maxHeadWords = 4
	maxDollarTag = 64
	maxPinReason = 8
)

// scanSQL reads one whole piece of SQL.
func scanSQL(sql []byte) scanFindings {
	var s scanner
	s.feed(sql)
	return s.finish()
}

// feed reads the next piece of the text.
//
// The loop takes the common runs in strides: the rest of a word, and the body
// of a string literal or a line comment, which hold nothing to look at.
func (s *scanner) feed(p []byte) {
	for i := 0; i < len(p); i++ {
		c := p[i]
		switch {
		case s.mode == scanCode && s.pending == 0 && s.wordLen > 0 && wordByte(c):
			s.appendWord(c)
			continue
		case s.mode == scanString && !s.skip && !s.quote && !s.escapes:
			if j := bytes.IndexByte(p[i:], '\''); j > 0 {
				i += j - 1
				continue
			} else if j < 0 {
				return
			}
		case s.mode == scanLineComment:
			if j := bytes.IndexByte(p[i:], '\n'); j > 0 {
				i += j - 1
				continue
			} else if j < 0 {
				return
			}
		}
		s.step(c)
	}
}

// finish ends the text and reports what it does. The scanner is ready for the
// next text afterwards.
func (s *scanner) finish() scanFindings {
	s.flushPending()
	s.endWord()
	s.endStatement()
	found := s.found
	*s = scanner{}
	return found
}

func (s *scanner) step(c byte) {
	switch s.mode {
	case scanLineComment:
		if c == '\n' {
			s.mode = scanCode
		}
	case scanBlockComment:
		s.blockComment(c)
	case scanString:
		s.inString(c)
	case scanIdentifier:
		s.inIdentifier(c)
	case scanDollarTag:
		s.inDollarTag(c)
	case scanDollarBody:
		s.inDollarBody(c)
	default:
		s.code(c)
	}
}

func (s *scanner) code(c byte) {
	if s.pending != 0 {
		first := s.pending
		s.pending = 0
		switch {
		case first == '-' && c == '-':
			s.endWord()
			s.mode = scanLineComment
			return
		case first == '/' && c == '*':
			s.endWord()
			s.mode, s.depth = scanBlockComment, 1
			return
		}
		s.punctuation(first)
	}

	switch {
	case c == '-' || c == '/':
		s.pending = c
	case c == '\'':
		// E'...' and e'...' are the escape-string form; the E is not a word.
		s.escapes = s.wordLen == 1 && (s.word[0] == 'E' || s.word[0] == 'e')
		if s.escapes {
			s.wordLen = 0
		}
		s.endWord()
		s.callLen = 0
		s.mode = scanString
	case c == '"':
		s.endWord()
		s.callLen = 0
		s.mode = scanIdentifier
	case c == '$' && s.wordLen == 0:
		s.tagLen = 0
		s.mode = scanDollarTag
	case wordByte(c):
		s.appendWord(c)
	default:
		s.punctuation(c)
	}
}

// punctuation handles a character that ends a word in code.
func (s *scanner) punctuation(c byte) {
	s.endWord()
	switch c {
	case '(':
		if s.callLen > 0 {
			s.function(s.call[:s.callLen])
		}
		s.callLen = 0
	case ';':
		s.callLen = 0
		s.endStatement()
	case ' ', '\t', '\n', '\r', '\f', '\v':
		// A name and its '(' may be apart.
	case '=':
		s.last, s.callLen = lastTo, 0
	default:
		s.callLen = 0
	}
}

func (s *scanner) flushPending() {
	if s.mode == scanCode && s.pending != 0 {
		c := s.pending
		s.pending = 0
		s.punctuation(c)
	}
}

func (s *scanner) blockComment(c byte) {
	switch {
	case s.pending == '/' && c == '*':
		s.pending, s.depth = 0, s.depth+1
	case s.pending == '*' && c == '/':
		s.pending, s.depth = 0, s.depth-1
		if s.depth == 0 {
			s.mode = scanCode
		}
	case c == '/' || c == '*':
		s.pending = c
	default:
		s.pending = 0
	}
}

func (s *scanner) inString(c byte) {
	switch {
	case s.skip:
		s.skip = false
	case s.quote:
		s.quote = false
		if c != '\'' {
			s.mode, s.escapes = scanCode, false
			s.code(c)
		}
	case c == '\\' && s.escapes:
		s.skip = true
	case c == '\'':
		s.quote = true
	}
}

// inIdentifier reads a quoted identifier as a word, so SET "search_path" and
// LISTEN "orders" are read as their names.
func (s *scanner) inIdentifier(c byte) {
	switch {
	case s.quote:
		s.quote = false
		if c == '"' {
			s.appendWord(c)
			return
		}
		s.mode = scanCode
		s.code(c)
	case c == '"':
		s.quote = true
	default:
		s.appendWord(c)
	}
}

// inDollarTag reads what follows a '$': a dollar quote's tag, or a parameter
// such as $1, which is not a quote at all.
func (s *scanner) inDollarTag(c byte) {
	switch {
	case c == '$':
		s.mode, s.matching = scanDollarBody, false
	case wordByte(c) && c != '$' && c != '.' && !(s.tagLen == 0 && digit(c)) && s.tagLen < maxDollarTag:
		s.tag[s.tagLen] = c
		s.tagLen++
	default:
		// A parameter, or not a tag after all: back to code with this
		// character, the '$' and whatever followed it being no word.
		s.mode = scanCode
		s.code(c)
	}
}

func (s *scanner) inDollarBody(c byte) {
	if c == '$' {
		if s.matching && s.match == s.tagLen {
			s.mode, s.matching = scanCode, false
			return
		}
		s.matching, s.match = true, 0
		return
	}
	if s.matching && s.match < s.tagLen && s.tag[s.match] == c {
		s.match++
		return
	}
	s.matching = false
}

func (s *scanner) appendWord(c byte) {
	if s.wordLen < maxWord {
		s.word[s.wordLen] = c
		s.wordLen++
	}
}

// endWord takes the word just read, if any. It allocates nothing: this runs
// for every word of every statement a pool forwards.
func (s *scanner) endWord() {
	if s.wordLen == 0 {
		return
	}
	word := s.word[:s.wordLen]
	s.wordLen = 0

	if s.heads < maxHeadWords {
		s.headLen[s.heads] = copy(s.head[s.heads][:], word)
		s.heads++
	}
	switch {
	case s.last == lastWith && fold(word, "HOLD"):
		s.hold = true
	case s.last == lastInto && (fold(word, "TEMP") || fold(word, "TEMPORARY")):
		s.tempInto = true
	case s.last == lastTo && fold(word, "DEFAULT"):
		s.toDefault = true
	}
	switch {
	case fold(word, "WITH"):
		s.last = lastWith
	case fold(word, "INTO"):
		s.last = lastInto
	case fold(word, "TO"):
		s.last = lastTo
	default:
		s.last = lastOther
	}
	s.callLen = copy(s.call[:], word)
}

// function looks at a call by name; a schema-qualified one by its last part.
func (s *scanner) function(name []byte) {
	if i := bytes.LastIndexByte(name, '.'); i >= 0 {
		name = name[i+1:]
	}
	switch {
	case fold(name, "PG_ADVISORY_LOCK"), fold(name, "PG_ADVISORY_LOCK_SHARED"),
		fold(name, "PG_TRY_ADVISORY_LOCK"), fold(name, "PG_TRY_ADVISORY_LOCK_SHARED"):
		s.pin("advisory lock")
	case fold(name, "PG_ADVISORY_UNLOCK"), fold(name, "PG_ADVISORY_UNLOCK_SHARED"), fold(name, "PG_ADVISORY_UNLOCK_ALL"):
		s.found.clears = true
	case fold(name, "SET_CONFIG"):
		// set_config(name, value, false) is a SET, and with true a SET LOCAL,
		// which is gone at the transaction's end. Which one it is lies in an
		// argument this does not evaluate, so it pins and asks for a look.
		s.pin("set_config")
		s.found.clears = true
	}
}

// fold reports whether word is upper, ignoring ASCII case.
func fold(word []byte, upper string) bool {
	if len(word) != len(upper) {
		return false
	}
	for i := range len(word) {
		c := word[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != upper[i] {
			return false
		}
	}
	return true
}

// endStatement reads the statement just ended by its first words.
func (s *scanner) endStatement() {
	defer s.resetStatement()
	if s.heads == 0 {
		return
	}
	word := func(i int) []byte {
		if i < s.heads {
			return s.head[i][:s.headLen[i]]
		}
		return nil
	}
	first := word(0)

	switch {
	case fold(first, "SET"):
		s.set(word(1), word(2))
	case fold(first, "RESET"), fold(first, "DISCARD"), fold(first, "UNLISTEN"),
		fold(first, "CLOSE"), fold(first, "DEALLOCATE"), fold(first, "DROP"):
		s.found.clears = true
	case fold(first, "LISTEN"):
		s.pin(named("LISTEN", word(1)))
	case fold(first, "CREATE"):
		for i := 1; i < s.heads; i++ {
			if fold(word(i), "TEMP") || fold(word(i), "TEMPORARY") {
				s.pin("temporary table")
			}
		}
	case fold(first, "DECLARE"):
		if s.hold {
			s.pin("cursor WITH HOLD")
		}
	case fold(first, "PREPARE"):
		if !fold(word(1), "TRANSACTION") {
			s.pin(named("PREPARE", word(1)))
		}
	}
	if s.tempInto {
		s.pin("temporary table")
	}
}

// named is a reason with the name it is about, when there is one.
func named(what string, name []byte) string {
	if len(name) == 0 {
		return what
	}
	return what + " " + string(name)
}

// set reads a SET statement. SET LOCAL, SET TRANSACTION and SET CONSTRAINTS
// last only to the transaction's end, which transaction pooling already waits
// for; any other SET outlives it.
func (s *scanner) set(w1, w2 []byte) {
	switch {
	case fold(w1, "LOCAL"), fold(w1, "TRANSACTION"), fold(w1, "CONSTRAINTS"):
		return
	case fold(w1, "SESSION"):
		switch {
		case fold(w2, "CHARACTERISTICS"):
			s.pin("SET SESSION CHARACTERISTICS")
		case fold(w2, "AUTHORIZATION"):
			s.pin("SET SESSION AUTHORIZATION")
		default:
			s.pin(named("SET", w2))
		}
	case fold(w1, "ROLE"):
		s.pin("SET ROLE")
	default:
		s.pin(named("SET", w1))
	}
	if s.toDefault {
		// SET x TO DEFAULT is a RESET: it may leave nothing behind.
		s.found.clears = true
	}
}

func (s *scanner) pin(reason string) {
	if !slices.Contains(s.found.pins, reason) && len(s.found.pins) < maxPinReason {
		s.found.pins = append(s.found.pins, reason)
	}
}

func (s *scanner) resetStatement() {
	s.heads, s.last, s.callLen = 0, lastOther, 0
	s.hold, s.tempInto, s.toDefault = false, false, false
}

func wordByte(c byte) bool {
	return c == '_' || c == '$' || c == '.' || digit(c) || (c|0x20 >= 'a' && c|0x20 <= 'z') || c >= 0x80
}

func digit(c byte) bool { return c >= '0' && c <= '9' }
