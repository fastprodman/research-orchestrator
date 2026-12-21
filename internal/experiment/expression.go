package experiment

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"strconv"
)

type evaluation func(row) (float64, error)

type expression struct {
	eval  evaluation
	nodes int
}

func compileExpression(text string) (expression, error) {
	if text == "" || len(text) > 1024 {
		return expression{}, errors.New("expression is empty or too long")
	}
	node, err := parser.ParseExpr(text)
	if err != nil {
		return expression{}, errors.New("invalid numerical expression syntax")
	}
	compiler := expressionCompiler{}
	eval, err := compiler.compile(node, 0)
	return expression{eval: eval, nodes: compiler.nodes}, err
}

type expressionCompiler struct{ nodes int }

func (c *expressionCompiler) compile(node ast.Expr, depth int) (evaluation, error) {
	c.nodes++
	if c.nodes > 128 || depth > 32 {
		return nil, errors.New("expression complexity exceeds limit")
	}
	switch expr := node.(type) {
	case *ast.BasicLit:
		if expr.Kind != token.INT && expr.Kind != token.FLOAT {
			return nil, errors.New("only numeric literals are supported")
		}
		value, err := strconv.ParseFloat(expr.Value, 64)
		if err != nil || !finiteNumber(value) {
			return nil, errors.New("invalid numeric literal")
		}
		return func(row) (float64, error) { return value, nil }, nil
	case *ast.Ident:
		return column(expr.Name), nil
	case *ast.ParenExpr:
		return c.compile(expr.X, depth+1)
	case *ast.UnaryExpr:
		if expr.Op != token.ADD && expr.Op != token.SUB && expr.Op != token.NOT {
			return nil, errors.New("unsupported unary operator")
		}
		value, err := c.compile(expr.X, depth+1)
		if err != nil {
			return nil, err
		}
		return func(r row) (float64, error) {
			n, err := value(r)
			if err != nil {
				return 0, err
			}
			if expr.Op == token.SUB {
				return -n, nil
			}
			if expr.Op == token.NOT {
				return truth(n == 0), nil
			}
			return n, nil
		}, nil
	case *ast.BinaryExpr:
		return c.compileBinary(expr, depth)
	case *ast.CallExpr:
		return c.compileCall(expr, depth)
	default:
		return nil, errors.New("unsupported expression construct")
	}
}

func truth(value bool) float64 {
	if value {
		return 1
	}
	return 0
}

func column(name string) evaluation {
	return func(r row) (float64, error) {
		if value, ok := r[name]; ok {
			return value, nil
		}
		return 0, fmt.Errorf("numeric column %q is unavailable", name)
	}
}

type binaryOperation func(float64, float64) float64

var binaryOperations = map[token.Token]binaryOperation{
	token.ADD:  func(a, b float64) float64 { return a + b },
	token.SUB:  func(a, b float64) float64 { return a - b },
	token.MUL:  func(a, b float64) float64 { return a * b },
	token.QUO:  func(a, b float64) float64 { return a / b },
	token.REM:  math.Mod,
	token.EQL:  func(a, b float64) float64 { return truth(a == b) },
	token.NEQ:  func(a, b float64) float64 { return truth(a != b) },
	token.LSS:  func(a, b float64) float64 { return truth(a < b) },
	token.LEQ:  func(a, b float64) float64 { return truth(a <= b) },
	token.GTR:  func(a, b float64) float64 { return truth(a > b) },
	token.GEQ:  func(a, b float64) float64 { return truth(a >= b) },
	token.LAND: func(a, b float64) float64 { return truth(a != 0 && b != 0) },
	token.LOR:  func(a, b float64) float64 { return truth(a != 0 || b != 0) },
}

func (c *expressionCompiler) compileBinary(expr *ast.BinaryExpr, depth int) (evaluation, error) {
	operation, ok := binaryOperations[expr.Op]
	if !ok {
		return nil, errors.New("unsupported binary operator")
	}
	left, err := c.compile(expr.X, depth+1)
	if err != nil {
		return nil, err
	}
	right, err := c.compile(expr.Y, depth+1)
	if err != nil {
		return nil, err
	}
	return func(r row) (float64, error) {
		a, err := left(r)
		if err != nil {
			return 0, err
		}
		if expr.Op == token.LAND && a == 0 {
			return 0, nil
		}
		if expr.Op == token.LOR && a != 0 {
			return 1, nil
		}
		b, err := right(r)
		if err != nil {
			return 0, err
		}
		return checked(operation(a, b))
	}, nil
}

var unaryFunctions = map[string]func(float64) float64{
	"abs": math.Abs, "sqrt": math.Sqrt, "exp": math.Exp, "log": math.Log,
	"log10": math.Log10, "sin": math.Sin, "cos": math.Cos, "tan": math.Tan,
	"floor": math.Floor, "ceil": math.Ceil, "round": math.Round,
}

var binaryFunctions = map[string]func(float64, float64) float64{
	"pow": math.Pow, "min": math.Min, "max": math.Max,
}

func (c *expressionCompiler) compileCall(expr *ast.CallExpr, depth int) (evaluation, error) {
	name, ok := expr.Fun.(*ast.Ident)
	if !ok || expr.Ellipsis.IsValid() {
		return nil, errors.New("only named numerical functions are supported")
	}
	if name.Name == "col" {
		if len(expr.Args) != 1 {
			return nil, errors.New("col requires one string column name")
		}
		literal, ok := expr.Args[0].(*ast.BasicLit)
		if !ok || literal.Kind != token.STRING {
			return nil, errors.New("col requires a string literal")
		}
		header, err := strconv.Unquote(literal.Value)
		if err != nil || header == "" {
			return nil, errors.New("invalid column name")
		}
		return column(header), nil
	}
	if function, ok := unaryFunctions[name.Name]; ok && len(expr.Args) == 1 {
		value, err := c.compile(expr.Args[0], depth+1)
		if err != nil {
			return nil, err
		}
		return func(r row) (float64, error) {
			x, err := value(r)
			if err != nil {
				return 0, err
			}
			return checked(function(x))
		}, nil
	}
	if function, ok := binaryFunctions[name.Name]; ok && len(expr.Args) == 2 {
		left, err := c.compile(expr.Args[0], depth+1)
		if err != nil {
			return nil, err
		}
		right, err := c.compile(expr.Args[1], depth+1)
		if err != nil {
			return nil, err
		}
		return func(r row) (float64, error) {
			a, err := left(r)
			if err != nil {
				return 0, err
			}
			b, err := right(r)
			if err != nil {
				return 0, err
			}
			return checked(function(a, b))
		}, nil
	}
	return nil, errors.New("unsupported function or argument count")
}

func checked(value float64) (float64, error) {
	if !finiteNumber(value) {
		return 0, errors.New("numerical expression produced a nonfinite result")
	}
	return value, nil
}
