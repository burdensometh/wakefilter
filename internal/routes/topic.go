// Package routes manages topic matching, subscription generations, and delivery queues.
// Its registry is owned by the relay's commit lock.
package routes

import (
	"errors"
	"fmt"
	"strings"
)

const (
	MaxTopicBytes = 128
	maxTopicParts = 12
	maxSelectors  = 16
)

type Topic struct {
	name  string
	parts []string
}

func ParseTopic(name string) (Topic, error) {
	parts, err := splitTopic(name, false)
	if err != nil {
		return Topic{}, err
	}
	return Topic{name: name, parts: parts}, nil
}

func (t Topic) String() string { return t.name }

type Selector struct {
	Include []string `json:"include"`
	Exclude []string `json:"exclude,omitempty"`
}

type expression struct {
	parts []string
}

type Filter struct {
	spec    Selector
	include []expression
	exclude []expression
}

func Compile(spec Selector) (Filter, error) {
	if len(spec.Include) == 0 {
		return Filter{}, errors.New("selector needs at least one include expression")
	}
	if len(spec.Include)+len(spec.Exclude) > maxSelectors {
		return Filter{}, fmt.Errorf("at most %d expressions are allowed", maxSelectors)
	}
	include, err := compileList(spec.Include)
	if err != nil {
		return Filter{}, fmt.Errorf("include: %w", err)
	}
	exclude, err := compileList(spec.Exclude)
	if err != nil {
		return Filter{}, fmt.Errorf("exclude: %w", err)
	}
	return Filter{
		spec: Selector{
			Include: append([]string(nil), spec.Include...),
			Exclude: append([]string(nil), spec.Exclude...),
		},
		include: include,
		exclude: exclude,
	}, nil
}

func compileList(input []string) ([]expression, error) {
	result := make([]expression, 0, len(input))
	seen := make(map[string]struct{}, len(input))
	for _, raw := range input {
		if _, exists := seen[raw]; exists {
			return nil, fmt.Errorf("duplicate expression %q", raw)
		}
		parts, err := splitTopic(raw, true)
		if err != nil {
			return nil, fmt.Errorf("%q: %w", raw, err)
		}
		seen[raw] = struct{}{}
		result = append(result, expression{parts: parts})
	}
	return result, nil
}

func splitTopic(raw string, pattern bool) ([]string, error) {
	if len(raw) == 0 || len(raw) > MaxTopicBytes {
		return nil, fmt.Errorf("topic length must be between 1 and %d bytes", MaxTopicBytes)
	}
	parts := strings.Split(raw, ".")
	if len(parts) > maxTopicParts {
		return nil, fmt.Errorf("topic has more than %d components", maxTopicParts)
	}
	for index, part := range parts {
		switch {
		case pattern && part == "*":
		case pattern && part == "**":
			if index != len(parts)-1 {
				return nil, errors.New("recursive wildcard must be terminal")
			}
		case !validComponent(part):
			return nil, fmt.Errorf("invalid topic component at position %d", index+1)
		}
	}
	return parts, nil
}

func validComponent(value string) bool {
	if value == "" || len(value) > 32 {
		return false
	}
	for _, ch := range value {
		letter := 'a' <= ch && ch <= 'z'
		digit := '0' <= ch && ch <= '9'
		if !letter && !digit && ch != '-' && ch != '_' {
			return false
		}
	}
	return true
}

func (f Filter) Matches(topic Topic) bool {
	for _, rule := range f.exclude {
		if rule.matches(topic.parts) {
			return false
		}
	}
	for _, rule := range f.include {
		if rule.matches(topic.parts) {
			return true
		}
	}
	return false
}

// excluded reports whether any exclude rule covers the topic. The match index
// applies it only to subscriptions an include expression already selected.
func (f Filter) excluded(parts []string) bool {
	for _, rule := range f.exclude {
		if rule.matches(parts) {
			return true
		}
	}
	return false
}

func (f Filter) View() Selector {
	return Selector{
		Include: append([]string(nil), f.spec.Include...),
		Exclude: append([]string(nil), f.spec.Exclude...),
	}
}

func (rule expression) matches(parts []string) bool {
	for i, part := range rule.parts {
		switch {
		case part == "**":
			return true
		case i >= len(parts):
			return false
		case part != "*" && part != parts[i]:
			return false
		}
	}
	return len(parts) == len(rule.parts)
}
