package fakestorage

import (
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"sync"
)

var errInvalidFieldSelection = errors.New("invalid field selection")

// fieldNode is one node of a parsed Google API fields selection. When all is
// true the whole value is selected; otherwise children restricts the object to
// the named fields.
type fieldNode struct {
	children map[string]*fieldNode
	all      bool
}

type fieldParser struct {
	input string
	pos   int
}

func parseFieldSelection(fields string) (*fieldNode, error) {
	p := fieldParser{input: fields}
	root := &fieldNode{children: make(map[string]*fieldNode)}
	if err := p.parseList(root); err != nil {
		return nil, err
	}
	p.skipSpaces()
	if p.pos != len(p.input) || len(root.children) == 0 {
		return nil, errInvalidFieldSelection
	}
	return root, nil
}

func (p *fieldParser) parseList(node *fieldNode) error {
	for {
		p.skipSpaces()
		if err := p.parsePath(node); err != nil {
			return err
		}
		p.skipSpaces()
		if p.pos == len(p.input) || p.input[p.pos] == ')' {
			return nil
		}
		if p.input[p.pos] != ',' {
			return errInvalidFieldSelection
		}
		p.pos++
		p.skipSpaces()
		if p.pos == len(p.input) || p.input[p.pos] == ')' {
			return errInvalidFieldSelection
		}
	}
}

func (p *fieldParser) parsePath(root *fieldNode) error {
	cur := root
	for {
		p.skipSpaces()
		name := p.parseName()
		if name == "" {
			return errInvalidFieldSelection
		}
		node := cur.children[name]
		if node == nil {
			node = &fieldNode{}
			if cur.children == nil {
				cur.children = make(map[string]*fieldNode)
			}
			cur.children[name] = node
		}
		p.skipSpaces()
		if p.pos < len(p.input) && p.input[p.pos] == '(' {
			p.pos++
			p.skipSpaces()
			if p.pos >= len(p.input) || p.input[p.pos] == ')' {
				return errInvalidFieldSelection
			}
			if node.children == nil {
				node.children = make(map[string]*fieldNode)
			}
			if err := p.parseList(node); err != nil {
				return err
			}
			if p.pos >= len(p.input) || p.input[p.pos] != ')' {
				return errInvalidFieldSelection
			}
			p.pos++
			return nil
		}
		if p.pos < len(p.input) && (p.input[p.pos] == '/' || p.input[p.pos] == '.') {
			p.pos++
			cur = node
			continue
		}
		node.all = true
		return nil
	}
}

func (p *fieldParser) parseName() string {
	if p.pos < len(p.input) && p.input[p.pos] == '*' {
		p.pos++
		return "*"
	}
	start := p.pos
	for p.pos < len(p.input) {
		c := p.input[p.pos]
		if c == ',' || c == '(' || c == ')' || c == '/' || c == '.' || c == '*' ||
			c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			break
		}
		p.pos++
	}
	return p.input[start:p.pos]
}

func (p *fieldParser) skipSpaces() {
	for p.pos < len(p.input) {
		switch p.input[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

// applyFieldSelection filters data according to a Google API fields selection
// expression, returning an error when a requested field does not exist.
func applyFieldSelection(data any, fields string) (any, error) {
	root, err := parseFieldSelection(fields)
	if err != nil {
		return nil, err
	}
	v := reflect.ValueOf(data)
	if !v.IsValid() {
		return nil, nil
	}
	filtered, err := filterFieldValue(v, root, nil)
	if err != nil {
		return nil, err
	}
	return filtered.Interface(), nil
}

func filterFieldValue(v reflect.Value, node *fieldNode, elemType reflect.Type) (reflect.Value, error) {
	for v.IsValid() && (v.Kind() == reflect.Interface || v.Kind() == reflect.Pointer) {
		if v.IsNil() {
			if v.Kind() == reflect.Pointer && len(node.children) > 0 {
				if err := validateFieldSelectionType(v.Type(), node); err != nil {
					return reflect.Value{}, err
				}
			}
			return v, nil
		}
		v = v.Elem()
	}
	if !v.IsValid() {
		return v, nil
	}
	if node.all {
		if len(node.children) > 0 {
			if err := validateValueType(v, node, elemType); err != nil {
				return reflect.Value{}, err
			}
		}
		return v, nil
	}
	if star, ok := node.children["*"]; ok && star.all {
		if len(node.children) > 1 {
			if err := validateValueType(v, node, elemType); err != nil {
				return reflect.Value{}, err
			}
		}
		return v, nil
	}
	switch v.Kind() {
	case reflect.Struct:
		out := make(map[string]any)
		var listItemsType reflect.Type
		if lr, ok := v.Interface().(listResponse); ok {
			listItemsType = lr.itemsType
		}
		for name, child := range node.children {
			if name == "*" {
				for fieldName, field := range jsonStructFields(v.Type()) {
					fv := fieldValueByIndex(v, field.index)
					if !fv.IsValid() {
						if !field.omitEmpty {
							out[fieldName] = nil
						}
						continue
					}
					if child.all {
						if len(child.children) > 0 {
							if err := validateValueType(fv, child, nil); err != nil {
								return reflect.Value{}, err
							}
						}
						if !field.omitEmpty || !isEmptyValue(fv) {
							out[fieldName] = fieldJSONValue(fv, field)
						}
						continue
					}
					filtered, err := filterFieldValue(fv, child, nil)
					if err != nil {
						return reflect.Value{}, err
					}
					if !field.omitEmpty || !isEmptyValue(fv) {
						out[fieldName] = filtered.Interface()
					}
				}
				continue
			}
			field, ok := jsonStructFields(v.Type())[name]
			if !ok {
				return reflect.Value{}, errInvalidFieldSelection
			}
			fv := fieldValueByIndex(v, field.index)
			if !fv.IsValid() {
				if !field.omitEmpty {
					out[name] = nil
				}
				continue
			}
			var childElemType reflect.Type
			if name == "items" {
				childElemType = listItemsType
			}
			if child.all {
				if len(child.children) > 0 {
					if err := validateValueType(fv, child, childElemType); err != nil {
						return reflect.Value{}, err
					}
				}
				if !field.omitEmpty || !isEmptyValue(fv) {
					out[name] = fieldJSONValue(fv, field)
				}
				continue
			}
			filtered, err := filterFieldValue(fv, child, childElemType)
			if err != nil {
				return reflect.Value{}, err
			}
			if !field.omitEmpty || !isEmptyValue(fv) {
				out[name] = filtered.Interface()
			}
		}
		return reflect.ValueOf(out), nil
	case reflect.Slice, reflect.Array:
		if v.Len() == 0 && len(node.children) > 0 {
			t := v.Type().Elem()
			if t.Kind() == reflect.Interface && elemType != nil {
				t = elemType
			}
			if err := validateFieldSelectionType(t, node); err != nil {
				return reflect.Value{}, err
			}
		}
		if v.Kind() == reflect.Slice && v.IsNil() {
			return v, nil
		}
		out := make([]any, v.Len())
		for i := 0; i < v.Len(); i++ {
			elem, err := filterFieldValue(v.Index(i), node, nil)
			if err != nil {
				return reflect.Value{}, err
			}
			out[i] = elem.Interface()
		}
		return reflect.ValueOf(out), nil
	case reflect.Map:
		if v.IsNil() {
			return v, nil
		}
		if v.Type().Key().Kind() != reflect.String {
			return reflect.Value{}, errInvalidFieldSelection
		}
		out := make(map[string]any, len(node.children))
		for name, child := range node.children {
			if name == "*" {
				iter := v.MapRange()
				for iter.Next() {
					var filtered reflect.Value
					var err error
					if child.all {
						filtered = iter.Value()
					} else if filtered, err = filterFieldValue(iter.Value(), child, nil); err != nil {
						return reflect.Value{}, err
					}
					out[iter.Key().String()] = filtered.Interface()
				}
				continue
			}
			mv := v.MapIndex(reflect.ValueOf(name).Convert(v.Type().Key()))
			if !mv.IsValid() {
				return reflect.Value{}, errInvalidFieldSelection
			}
			if child.all {
				out[name] = mv.Interface()
				continue
			}
			filtered, err := filterFieldValue(mv, child, nil)
			if err != nil {
				return reflect.Value{}, err
			}
			out[name] = filtered.Interface()
		}
		return reflect.ValueOf(out), nil
	default:
		return reflect.Value{}, errInvalidFieldSelection
	}
}

func unwrapType(v reflect.Value) reflect.Type {
	for v.IsValid() && (v.Kind() == reflect.Interface || v.Kind() == reflect.Pointer) {
		if v.IsNil() {
			break
		}
		v = v.Elem()
	}
	if !v.IsValid() {
		return nil
	}
	return v.Type()
}

func validateValueType(v reflect.Value, node *fieldNode, elemType reflect.Type) error {
	t := v.Type()
	if v.Kind() == reflect.Slice || v.Kind() == reflect.Array {
		t = v.Type().Elem()
		if t.Kind() == reflect.Interface {
			switch {
			case v.Len() > 0:
				t = unwrapType(v.Index(0))
			case elemType != nil:
				t = elemType
			}
		}
	}
	return validateFieldSelectionType(t, node)
}

func validateFieldSelectionType(t reflect.Type, node *fieldNode) error {
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == nil || len(node.children) == 0 {
		return nil
	}
	switch t.Kind() {
	case reflect.Interface:
		return nil
	case reflect.Struct:
		fields := jsonStructFields(t)
		for name, child := range node.children {
			if name == "*" {
				continue
			}
			field, ok := fields[name]
			if !ok {
				return errInvalidFieldSelection
			}
			if len(child.children) > 0 {
				if err := validateFieldSelectionType(field.fieldType, child); err != nil {
					return err
				}
			}
		}
		return nil
	case reflect.Slice, reflect.Array:
		return validateFieldSelectionType(t.Elem(), node)
	case reflect.Map:
		return nil
	default:
		return errInvalidFieldSelection
	}
}

type jsonFieldInfo struct {
	index     []int
	omitEmpty bool
	asString  bool
	fieldType reflect.Type
}

var jsonStructFieldsCache sync.Map

func jsonStructFields(t reflect.Type) map[string]jsonFieldInfo {
	if cached, ok := jsonStructFieldsCache.Load(t); ok {
		return cached.(map[string]jsonFieldInfo)
	}
	fields := make(map[string]jsonFieldInfo)
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.PkgPath != "" && !f.Anonymous {
			continue
		}
		name, omitEmpty, asString := parseJSONTag(f)
		if name == "-" {
			continue
		}
		if f.Anonymous && name == "" {
			ft := f.Type
			if ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct {
				for subName, sub := range jsonStructFields(ft) {
					if _, exists := fields[subName]; !exists {
						fields[subName] = jsonFieldInfo{
							index:     append([]int{i}, sub.index...),
							omitEmpty: sub.omitEmpty,
							asString:  sub.asString,
							fieldType: sub.fieldType,
						}
					}
				}
				continue
			}
		}
		if f.PkgPath != "" {
			continue
		}
		if name == "" {
			name = f.Name
		}
		if _, exists := fields[name]; !exists {
			fields[name] = jsonFieldInfo{
				index:     []int{i},
				omitEmpty: omitEmpty,
				asString:  asString,
				fieldType: f.Type,
			}
		}
	}
	jsonStructFieldsCache.Store(t, fields)
	return fields
}

func parseJSONTag(f reflect.StructField) (name string, omitEmpty, asString bool) {
	tag := f.Tag.Get("json")
	if tag == "-" {
		return "-", false, false
	}
	parts := strings.Split(tag, ",")
	for _, opt := range parts[1:] {
		switch opt {
		case "omitempty":
			omitEmpty = true
		case "string":
			asString = true
		}
	}
	return parts[0], omitEmpty, asString
}

func fieldJSONValue(v reflect.Value, field jsonFieldInfo) any {
	if !v.IsValid() {
		return nil
	}
	if !field.asString {
		return v.Interface()
	}
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		if v.IsNil() {
			return nil
		}
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Bool:
		return strconv.FormatBool(v.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(v.Int(), 10)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.FormatUint(v.Uint(), 10)
	case reflect.Float32, reflect.Float64:
		b, _ := json.Marshal(v.Float())
		return string(b)
	case reflect.String:
		b, _ := json.Marshal(v.String())
		return string(b)
	default:
		return v.Interface()
	}
}

func fieldValueByIndex(v reflect.Value, index []int) reflect.Value {
	for _, i := range index {
		if v.Kind() == reflect.Pointer {
			if v.IsNil() {
				return reflect.Value{}
			}
			v = v.Elem()
		}
		v = v.Field(i)
	}
	return v
}

func isEmptyValue(v reflect.Value) bool {
	if !v.IsValid() {
		return true
	}
	switch v.Kind() {
	case reflect.Array, reflect.Map, reflect.Slice, reflect.String:
		return v.Len() == 0
	case reflect.Bool:
		return !v.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int() == 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return v.Uint() == 0
	case reflect.Float32, reflect.Float64:
		return v.Float() == 0
	case reflect.Interface, reflect.Pointer:
		return v.IsNil()
	}
	return false
}
