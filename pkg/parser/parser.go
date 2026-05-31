package parser

import (
	"fmt"
	"strconv"
	"strings"
)

type Parser struct {
	input  string
	pos    int
	tokens []Token
}

type Token struct {
	Type  TokenType
	Value string
}

type TokenType int

const (
	TokenMetric TokenType = iota
	TokenLabel
	TokenOperator
	TokenNumber
	TokenString
	TokenLParen
	TokenRParen
	TokenComma
	TokenEOF
)

func New(input string) *Parser {
	return &Parser{
		input:  input,
		pos:    0,
		tokens: make([]Token, 0),
	}
}

func (p *Parser) Parse() (Expression, error) {
	if err := p.tokenize(); err != nil {
		return nil, fmt.Errorf("tokenize: %w", err)
	}
	return p.parseExpression()
}

func (p *Parser) tokenize() error {
	for p.pos < len(p.input) {
		ch := p.input[p.pos]

		if ch == ' ' || ch == '\t' || ch == '\n' {
			p.pos++
			continue
		}

		if ch == '(' {
			p.tokens = append(p.tokens, Token{Type: TokenLParen, Value: "("})
			p.pos++
			continue
		}

		if ch == ')' {
			p.tokens = append(p.tokens, Token{Type: TokenRParen, Value: ")"})
			p.pos++
			continue
		}

		if ch == ',' {
			p.tokens = append(p.tokens, Token{Type: TokenComma, Value: ","})
			p.pos++
			continue
		}

		if ch >= '0' && ch <= '9' {
			p.tokenizeNumber()
			continue
		}

		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_' {
			p.tokenizeIdentifier()
			continue
		}

		return fmt.Errorf("unexpected character: %c", ch)
	}

	p.tokens = append(p.tokens, Token{Type: TokenEOF, Value: ""})
	return nil
}

func (p *Parser) tokenizeNumber() {
	start := p.pos
	for p.pos < len(p.input) && (p.input[p.pos] >= '0' && p.input[p.pos] <= '9' || p.input[p.pos] == '.') {
		p.pos++
	}
	p.tokens = append(p.tokens, Token{Type: TokenNumber, Value: p.input[start:p.pos]})
}

func (p *Parser) tokenizeIdentifier() {
	start := p.pos
	for p.pos < len(p.input) && ((p.input[p.pos] >= 'a' && p.input[p.pos] <= 'z') || (p.input[p.pos] >= 'A' && p.input[p.pos] <= 'Z') || p.input[p.pos] == '_' || (p.input[p.pos] >= '0' && p.input[p.pos] <= '9')) {
		p.pos++
	}
	p.tokens = append(p.tokens, Token{Type: TokenMetric, Value: p.input[start:p.pos]})
}

func (p *Parser) parseExpression() (Expression, error) {
	return nil, fmt.Errorf("not implemented")
}

type Expression interface {
	Eval() (float64, error)
}

type MetricExpression struct {
	Name   string
	Labels map[string]string
}

func (m *MetricExpression) Eval() (float64, error) {
	return 0, nil
}

type BinaryExpression struct {
	Left     Expression
	Operator string
	Right    Expression
}

func (b *BinaryExpression) Eval() (float64, error) {
	left, err := b.Left.Eval()
	if err != nil {
		return 0, err
	}

	right, err := b.Right.Eval()
	if err != nil {
		return 0, err
	}

	switch b.Operator {
	case "+":
		return left + right, nil
	case "-":
		return left - right, nil
	case "*":
		return left * right, nil
	case "/":
		if right == 0 {
			return 0, fmt.Errorf("division by zero")
		}
		return left / right, nil
	default:
		return 0, fmt.Errorf("unknown operator: %s", b.Operator)
	}
}

type NumberExpression struct {
	Value float64
}

func (n *NumberExpression) Eval() (float64, error) {
	return n.Value, nil
}

func ParseMetricSelector(selector string) (string, map[string]string, error) {
	parts := strings.SplitN(selector, "{", 2)
	metricName := strings.TrimSpace(parts[0])

	labels := make(map[string]string)
	if len(parts) == 2 {
		labelStr := strings.TrimSuffix(parts[1], "}")
		labelPairs := strings.Split(labelStr, ",")

		for _, pair := range labelPairs {
			kv := strings.SplitN(pair, "=", 2)
			if len(kv) == 2 {
				key := strings.TrimSpace(kv[0])
				value := strings.Trim(strings.TrimSpace(kv[1]), "\"")
				labels[key] = value
			}
		}
	}

	return metricName, labels, nil
}

func ParseNumber(s string) (float64, error) {
	return strconv.ParseFloat(s, 64)
}
