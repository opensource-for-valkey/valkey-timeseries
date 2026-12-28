// Prints what Go's regexp package answers for label-matcher patterns, anchored as Prometheus
// anchors them. src/labels/regex.rs is tested against the output; see README.md.
//
// The first line is the JSON list of values. Each other line is a pattern, a tab, and the
// values it matches as a hex bit mask (bit 0 is the first value), or `error`.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"regexp"
	"strings"
)

var values = []string{
	"", "a", "b", "m", "z", "A", "K", "1", "8", "_", "-", "^", "]", "[", ":", "<", ">", "{", "}",
	",", "&", "~", "\\", "!", " ", "\t", "\n", "\x00", "\x0b", "aa", "ab", "a1", "a-", "<a>",
	"a{1", "a{,1}", ":]", "a]", "é", "Ω", "\u212a", "\a", "\f", "\r", "5", "x", "ǿ",
	"٣", "\x01", "x\x00y", "a\nb",
	"/", "\"", "#", "%", "'", ";", "=", "@", "`",
}

// Every sequence of up to -depth of these is tried, bare and as the body of a class.
var tokens = []string{
	"a", "1", "^", "-", ",", "[", "]", ":", "{", "}", "&&", "~", ".", "|", "?", "+", "*",
	`\`, `\\`, `\d`, `\D`, `\b`, `\<`, `\-`, `\]`, `\Q`, `\E`, `\1`, `\x41`, `\141`, `\pL`,
	`\p{^Greek}`, "[:alpha:]", "[:^alpha:]", "é",
}

// Longer patterns, and constructs the tokens do not build.
var extra = []string{
	`(?:a+)?`, `a(?:[0-9]+)?`, `a(?:b*)?`, `(?:a{2})?`, `(a+)?1?`, `a(?:b+)+?`,
	`[[:foo:]]`, `[[:^^alpha:]]`, `[[:]+`, `[a[:]]`, `[[::]]`, `[[:alpha]`,
	`[]-a]`, `[^]-a]`, `[\d-z]`, `[\pL-z]`, `[a--b]`, `[a-z&&[^m]]`, `[[a]`, `[[a]]`,
	`a{1}`, `a{01}`, `a{,1}`, `a{1,}`, `a{2,1}`, `a{1001}`, `(a{10}){100}`, `(a{10}){101}`,
	`(a{1000})*`, `a**`, `a{2}{3}`, `a*?`, `{2}`, `a|*`, `()`, `(|a)`, `(a`, `a)`,
	`\Qa.b\E+`, `\Q\E`, `\Q[\Ea`, `a\E`, `\x{41}`, `\x{110000}`, `\x{}`, `\x4`, `\xzz`, `\x{D800}`,
	`\0`, `\01`, `\08`, `\18`, `\400`, `\777`, `[\0-\x01]`,
	`\pN`, `\PL`, `\p{Greek}`, `\P{^Greek}`, `\p{^L}`, `\p{L}`, `\p{greek}`, `\p{Foo}`, `\p{}`,
	`\p{^}`, `\p`, `[\p{^Greek}]`, `[^\p{^Greek}]`, `[^\D]`, `[\W\d]`,
	`\a`, `\f`, `\t`, `\n`, `\r`, `\v`, `\A`, `\z`, `\Aa\z`, `\s`, `\S`, `\w`, `\W`, `\B`, `\C`,
	`\c`, `\e`, `\g`, `\G`, `\h`, `\k`, `\R`, `\u0041`, `\U00000041`, `\X`, `\y`, `\Z`, `\8`, `\9`,
	`\é`, `\_`, `\ `, `\!`, `\"`, `\#`, `\%`, `\&`, `\'`, `\/`, `\:`, `\;`, `\=`, `\>`, `\@`, `\,`,
	"\\`", `\~`, `[\A]`, `[\z]`, `[\b]`, `[\B]`, `[\Qa\E]`, `[\é]`, `[\_]`,
	`\<a\>`, `\babc\b`, `^a$`, `^^a$$`, `a^`, `$a`,
	`(?x)a b`, `(?x:a)`, `(?R)a`, `(?u)a`, `(?P<é>a)`, `(?P<a_1>a)`, `\p{Alphabetic}`, `\p{Emoji}`, `\p{^Emoji}`, `\p{sc=Greek}`, `(?P<a.b>a)`, `(?P<a[b>a)`,
	`((a{1000}){0,}){2}`, `((a{1000}){0}){2}`, `((a{10}){0,}){101}`, `a)(b`, `a(?i)*`, `(?i)*`,
	`(?i)ab?`, `(?i)a.*`, `(?i)k|a`, `a(?i)B`, `(?m)a$.*`, `(?m)a$\n^b`, `(?m)a.b`, `(?-s)a.b`, `(?-s)a.*`, `(?-s).*`, `(?U)a.*`,
	`a.*b`, `.*a.*`, `.*(?:a|b).*`, `a|b|ab`, `a[b1]`, `a{2}.*`, `.+`, `.*`, `^.*$`, `(?i).*A.*`,
	`(?i)k`, `(?i:A)`, `(?-i)a`, `(?s-i:a)`, `(?s).`, `(?-s).`, `(?m)^a$`, `(?U)a+`, `(?P<x>a)`,
	`(?<x>a)`, `(?P<x>a)(?P<x>a)`, `(?P<x-y>a)`,
	`(a{2}){500}*`,
	`[--b]`,
	`[[:digit:]-z]`,
	`[\141-\143]`,
	`[\PL-z]`,
	`[\d-a-z]`,
	`[\p{Greek}-z]`,
	`[\p{Greek}x]`,
	`[\s]`,
	`[\w-z]`,
	`[\x41-\x5a]`,
	`[^]a]`,
	`[a&b]`,
	`[a-\d]`,
	`[a-\pL]`,
	`[a~b]`,
	`\012`,
	`x\0y`,
	`(\Q\E?x)a #1`, `(\Q\E?i)a`, `(?i\Q\E)a`, `(?\Q\Ei)a`, `a+\Q\E?`, `a*\Q\E*`, `a\Q\E+`, `a\Q\E{2}`, `a\Q\E{`,
	`(?P<1>a)`, `(?P<>a)`, `(?P<x>?i)a`, `(?P<x>*a)`, `(?P<x>)`, `(?P<x>a|b)+`, `(?ii)a`, `(?i-i)a`, `(?)a`, `(?-)a`, `(?i-:a)`, `(?:)a`, `(?=a)`, `(?P=a)`, `(?P<a`, `(?i`, `\p{Cs}`,
	`((a{0}){2}){600}`, `((a{0,0}){2}){600}`, `((a{0}){32}){32}`,
	strings.Repeat("(", 300) + "a" + strings.Repeat(")", 300),
}

func main() {
	depth := flag.Int("depth", 2, "longest token sequence")
	flag.Parse()

	out := bufio.NewWriter(os.Stdout)
	defer out.Flush()
	header := json.NewEncoder(out)
	header.SetEscapeHTML(false)
	if err := header.Encode(values); err != nil {
		panic(err)
	}

	seen := map[string]bool{}
	answer := func(pattern string) {
		if seen[pattern] {
			return
		}
		seen[pattern] = true
		re, err := regexp.Compile("^(?s:" + pattern + ")$")
		if err != nil {
			fmt.Fprintf(out, "%s\terror\n", pattern)
			return
		}
		var mask uint64
		for i, value := range values {
			if re.MatchString(value) {
				mask |= 1 << i
			}
		}
		fmt.Fprintf(out, "%s\t%x\n", pattern, mask)
	}

	for _, pattern := range extra {
		answer(pattern)
	}
	var build func(prefix string, left int)
	build = func(prefix string, left int) {
		answer(prefix)
		answer("[" + prefix + "]")
		if left == 0 {
			return
		}
		for _, token := range tokens {
			build(prefix+token, left-1)
		}
	}
	build("", *depth)
}
