package store

import (
	"math"
	"strings"
	"unicode"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
)

const (
	MaxTokensPerDoc    = 16384
	MaxQueryTerms      = 32
	minTokenRuneLen    = 2
	maxTokenRuneLen    = 64
	ftTFScale          = 16.0
	defaultBM25K1      = 1.2
	defaultBM25B       = 0.75
)

var ftNormDecodeTable [256]float64

func init() {
	for i := 0; i < 256; i++ {
		// 4.4 fixed-point log2 encoding: covers [1 .. 63,348] tokens with <2.2% quantization error.
		ftNormDecodeTable[i] = math.Pow(2.0, float64(i)/16.0)
	}
}

func encodeDocLenNormByte(tokenCount int) byte {
	if tokenCount <= 1 {
		return 0
	}
	v := math.Round(16.0 * math.Log2(float64(tokenCount)))
	if v <= 0 {
		return 0
	}
	if v >= 255 {
		return 255
	}
	return byte(v)
}

func decodeDocLenNormByte(b byte) float64 {
	return ftNormDecodeTable[b]
}

var stopwordsEN = map[string]struct{}{
	"a": {}, "an": {}, "and": {}, "are": {}, "as": {}, "at": {}, "be": {}, "but": {}, "by": {},
	"for": {}, "from": {}, "has": {}, "have": {}, "he": {}, "in": {}, "is": {}, "it": {}, "its": {},
	"of": {}, "on": {}, "or": {}, "she": {}, "that": {}, "the": {}, "their": {}, "there": {},
	"these": {}, "they": {}, "this": {}, "to": {}, "was": {}, "we": {}, "were": {}, "will": {},
	"with": {}, "you": {}, "your": {},
}

var stopwordsES = map[string]struct{}{
	"al": {}, "como": {}, "con": {}, "contra": {}, "cual": {}, "cuando": {}, "de": {}, "del": {},
	"desde": {}, "donde": {}, "el": {}, "ella": {}, "ellas": {}, "ellos": {}, "en": {}, "entre": {},
	"era": {}, "es": {}, "esa": {}, "esas": {}, "ese": {}, "eso": {}, "esos": {}, "esta": {},
	"estas": {}, "este": {}, "esto": {}, "estos": {}, "fue": {}, "ha": {}, "han": {}, "hasta": {},
	"la": {}, "las": {}, "le": {}, "les": {}, "lo": {}, "los": {}, "mas": {}, "me": {}, "mi": {},
	"mis": {}, "muy": {}, "ni": {}, "no": {}, "nos": {}, "nosotros": {}, "nuestra": {}, "nuestro": {},
	"o": {}, "otra": {}, "otras": {}, "otro": {}, "otros": {}, "para": {}, "pero": {}, "por": {},
	"porque": {}, "que": {}, "quien": {}, "se": {}, "sea": {}, "ser": {}, "si": {}, "sin": {},
	"sobre": {}, "son": {}, "su": {}, "sus": {}, "tambien": {}, "te": {}, "ti": {}, "tiene": {},
	"todo": {}, "todos": {}, "tu": {}, "tus": {}, "un": {}, "una": {}, "unas": {}, "uno": {},
	"unos": {}, "usted": {}, "ustedes": {}, "ya": {}, "yo": {},
}

func isStopword(term, lang string) bool {
	switch lang {
	case "en":
		_, ok := stopwordsEN[term]
		return ok
	case "es":
		_, ok := stopwordsES[term]
		return ok
	default:
		return false
	}
}

func isCJKRune(r rune) bool {
	return unicode.Is(unicode.Han, r) ||
		unicode.Is(unicode.Hiragana, r) ||
		unicode.Is(unicode.Katakana, r) ||
		unicode.Is(unicode.Hangul, r)
}

// foldLatinRune maps accented Latin characters to their canonical lowercase ASCII base
// (preserving 'ñ' only when preserveEnie is true). Pure Go stdlib, zero allocations.
func foldLatinRune(r rune, preserveEnie bool) (rune, string) {
	if r < 0x80 {
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A'), ""
		}
		return r, ""
	}
	if preserveEnie && (r == 'ñ' || r == 'Ñ') {
		return 'ñ', ""
	}
	lr := unicode.ToLower(r)
	switch lr {
	case 'à', 'á', 'â', 'ã', 'ä', 'å', 'ā', 'ă', 'ą', 'ǎ', 'ǻ':
		return 'a', ""
	case 'æ', 'ǽ':
		return 0, "ae"
	case 'ç', 'ć', 'ĉ', 'ċ', 'č':
		return 'c', ""
	case 'ď', 'đ', 'ð':
		return 'd', ""
	case 'è', 'é', 'ê', 'ë', 'ē', 'ĕ', 'ė', 'ę', 'ě':
		return 'e', ""
	case 'ĝ', 'ğ', 'ġ', 'ģ':
		return 'g', ""
	case 'ĥ', 'ħ':
		return 'h', ""
	case 'ì', 'í', 'î', 'ï', 'ĩ', 'ī', 'ĭ', 'į', 'ı', 'ǐ':
		return 'i', ""
	case 'ĵ':
		return 'j', ""
	case 'ķ':
		return 'k', ""
	case 'ĺ', 'ļ', 'ľ', 'ŀ', 'ł':
		return 'l', ""
	case 'ñ', 'ń', 'ņ', 'ň', 'ŉ':
		return 'n', ""
	case 'ò', 'ó', 'ô', 'õ', 'ö', 'ø', 'ō', 'ŏ', 'ő', 'ǒ', 'ǿ':
		return 'o', ""
	case 'œ':
		return 0, "oe"
	case 'ŕ', 'ŗ', 'ř':
		return 'r', ""
	case 'ś', 'ŝ', 'ş', 'š', 'ș':
		return 's', ""
	case 'ß':
		return 0, "ss"
	case 'ţ', 'ť', 'ŧ', 'ț':
		return 't', ""
	case 'ù', 'ú', 'û', 'ü', 'ũ', 'ū', 'ŭ', 'ů', 'ű', 'ų', 'ǔ', 'ǖ', 'ǘ', 'ǚ', 'ǜ':
		return 'u', ""
	case 'ŵ':
		return 'w', ""
	case 'ý', 'ÿ', 'ŷ':
		return 'y', ""
	case 'ź', 'ż', 'ž':
		return 'z', ""
	}
	return lr, ""
}

// TokenizeText splits UTF-8 text into normalized tokens (folding diacritics, emitting CJK bigrams,
// filtering optional language stopwords, and enforcing min/max rune bounds and maxTokens).
func TokenizeText(text string, lang string, preserveEnie bool, maxTokens int) []string {
	if text == "" {
		return nil
	}
	if maxTokens <= 0 || maxTokens > MaxTokensPerDoc {
		maxTokens = MaxTokensPerDoc
	}
	lang = strings.ToLower(strings.TrimSpace(lang))

	var tokens []string
	wordBuf := make([]rune, 0, 32)
	cjkBuf := make([]rune, 0, 16)

	emitWord := func() {
		if len(wordBuf) == 0 {
			return
		}
		if len(wordBuf) >= minTokenRuneLen && len(wordBuf) <= maxTokenRuneLen && len(tokens) < maxTokens {
			tok := string(wordBuf)
			if !isStopword(tok, lang) {
				tokens = append(tokens, tok)
			}
		}
		wordBuf = wordBuf[:0]
	}

	emitCJK := func() {
		if len(cjkBuf) == 0 {
			return
		}
		if len(cjkBuf) == 1 {
			if len(tokens) < maxTokens {
				tokens = append(tokens, string(cjkBuf))
			}
		} else {
			for i := 0; i < len(cjkBuf)-1 && len(tokens) < maxTokens; i++ {
				tokens = append(tokens, string(cjkBuf[i:i+2]))
			}
		}
		cjkBuf = cjkBuf[:0]
	}

	for _, r := range text {
		if len(tokens) >= maxTokens {
			break
		}
		// Handle NFD combining diacritical marks (e.g. 'n' + U+0303 -> 'ñ' when preserveEnie is enabled).
		if unicode.Is(unicode.Mn, r) {
			if preserveEnie && r == '\u0303' && len(wordBuf) > 0 && wordBuf[len(wordBuf)-1] == 'n' {
				wordBuf[len(wordBuf)-1] = 'ñ'
			}
			continue
		}
		if isCJKRune(r) {
			emitWord()
			cjkBuf = append(cjkBuf, r)
			if len(cjkBuf) >= maxTokens*2 {
				emitCJK()
			}
			continue
		}
		emitCJK()
		if unicode.IsLetter(r) || unicode.IsNumber(r) {
			folded, multi := foldLatinRune(r, preserveEnie)
			if multi != "" {
				for _, mr := range multi {
					if len(wordBuf) <= maxTokenRuneLen {
						wordBuf = append(wordBuf, mr)
					}
				}
			} else if len(wordBuf) <= maxTokenRuneLen {
				wordBuf = append(wordBuf, folded)
			}
		} else {
			emitWord()
		}
	}
	emitCJK()
	emitWord()
	return tokens
}

type docFullTextAnalysis struct {
	scaledTFByTerm map[string]uint64
	totalTokens    int
	normByte       byte
}

func extractFullTextStringsFromRaw(raw bson.Raw, field string) []string {
	if len(raw) == 0 {
		return nil
	}
	var rv bson.RawValue
	var err error
	if strings.IndexByte(field, '.') < 0 {
		rv, err = raw.LookupErr(field)
	} else {
		rv, err = raw.LookupErr(strings.Split(field, ".")...)
	}
	if err != nil || rv.Type == bsontype.Null || rv.Type == bsontype.Undefined {
		return nil
	}
	switch rv.Type {
	case bsontype.String:
		s := rv.StringValue()
		if s != "" {
			return []string{s}
		}
	case bsontype.Array:
		elems, aErr := rv.Array().Values()
		if aErr != nil {
			return nil
		}
		out := make([]string, 0, len(elems))
		for _, el := range elems {
			if el.Type == bsontype.String {
				if s := el.StringValue(); s != "" {
					out = append(out, s)
				}
			}
		}
		return out
	}
	return nil
}

// analyzeDocumentFullText extracts and tokenizes all indexed fields of rawDoc for a fulltext IndexSpec.
func analyzeDocumentFullText(rawDoc []byte, spec IndexSpec) docFullTextAnalysis {
	if len(rawDoc) == 0 {
		return docFullTextAnalysis{}
	}
	if len(spec.PartialFilter) > 0 && !MatchesPartialFilter(bson.Raw(rawDoc), spec.PartialFilter) {
		return docFullTextAnalysis{}
	}
	var lang string
	var preserveEnie bool
	var weights map[string]float64
	if spec.FullText != nil {
		lang = spec.FullText.Language
		preserveEnie = spec.FullText.PreserveEnie
		weights = spec.FullText.Weights
	}

	raw := bson.Raw(rawDoc)
	tfFloat := make(map[string]float64)
	totalTokens := 0
	remaining := MaxTokensPerDoc

	for _, f := range spec.Fields {
		if remaining <= 0 {
			break
		}
		weight := 1.0
		if weights != nil {
			if w, ok := weights[f.Field]; ok && w > 0 && !math.IsNaN(w) && !math.IsInf(w, 0) {
				weight = w
			}
		}
		fragments := extractFullTextStringsFromRaw(raw, f.Field)
		for _, frag := range fragments {
			if remaining <= 0 {
				break
			}
			toks := TokenizeText(frag, lang, preserveEnie, remaining)
			if len(toks) == 0 {
				continue
			}
			totalTokens += len(toks)
			remaining -= len(toks)
			for _, t := range toks {
				tfFloat[t] += weight
			}
		}
	}
	if len(tfFloat) == 0 || totalTokens == 0 {
		return docFullTextAnalysis{}
	}
	scaled := make(map[string]uint64, len(tfFloat))
	for term, wf := range tfFloat {
		s := uint64(math.Round(wf * ftTFScale))
		if s < 1 {
			s = 1
		}
		scaled[term] = s
	}
	return docFullTextAnalysis{
		scaledTFByTerm: scaled,
		totalTokens:    totalTokens,
		normByte:       encodeDocLenNormByte(totalTokens),
	}
}

// documentMatchesFullTextPhrases verifies whether rawDoc contains every normalized phrase as a contiguous token sequence.
func documentMatchesFullTextPhrases(rawDoc []byte, spec IndexSpec, phraseTokens [][]string) bool {
	if len(phraseTokens) == 0 {
		return true
	}
	var lang string
	var preserveEnie bool
	if spec.FullText != nil {
		lang = spec.FullText.Language
		preserveEnie = spec.FullText.PreserveEnie
	}
	raw := bson.Raw(rawDoc)
	var fieldTokenSeqs [][]string
	remaining := MaxTokensPerDoc
	for _, f := range spec.Fields {
		for _, frag := range extractFullTextStringsFromRaw(raw, f.Field) {
			if remaining <= 0 {
				break
			}
			seq := TokenizeText(frag, lang, preserveEnie, remaining)
			if len(seq) > 0 {
				fieldTokenSeqs = append(fieldTokenSeqs, seq)
				remaining -= len(seq)
			}
		}
	}
	if len(fieldTokenSeqs) == 0 {
		return false
	}
	for _, pSeq := range phraseTokens {
		if len(pSeq) == 0 {
			continue
		}
		matched := false
		for _, fSeq := range fieldTokenSeqs {
			if containsTokenSubslice(fSeq, pSeq) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func containsTokenSubslice(haystack, needle []string) bool {
	if len(needle) == 0 {
		return true
	}
	if len(haystack) < len(needle) {
		return false
	}
	limit := len(haystack) - len(needle)
	for i := 0; i <= limit; i++ {
		if haystack[i] != needle[0] {
			continue
		}
		ok := true
		for j := 1; j < len(needle); j++ {
			if haystack[i+j] != needle[j] {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}
