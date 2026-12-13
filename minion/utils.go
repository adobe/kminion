package minion

import (
	"fmt"
	"regexp"
	"strings"
)

func (s *Service) IsGroupAllowed(groupName string, groupState string) bool {
	isAllowed := false
	for _, regex := range s.AllowedGroupIDsExpr {
		if regex.MatchString(groupName) {
			isAllowed = true
			break
		}
	}

	for _, regex := range s.IgnoredGroupIDsExpr {
		if regex.MatchString(groupName) {
			isAllowed = false
			break
		}
	}

	if isAllowed && groupState != "" {
		groupStatesMap := s.Cfg.ConsumerGroups.GetAllowedConsumerGroupStates()
		if len(groupStatesMap) > 0 {
			if _, ok := groupStatesMap[groupState]; !ok {
				isAllowed = false
			}
		}
	}
	return isAllowed
}

func (s *Service) IsTopicAllowed(topicName string) bool {
	isAllowed := false
	for _, regex := range s.AllowedTopicsExpr {
		if regex.MatchString(topicName) {
			isAllowed = true
			break
		}
	}

	for _, regex := range s.IgnoredTopicsExpr {
		if regex.MatchString(topicName) {
			isAllowed = false
			break
		}
	}
	return isAllowed
}

func compileRegex(expr string) (*regexp.Regexp, error) {
	if isDelimitedRegex(expr) {
		return regexp.Compile(expr[1 : len(expr)-1])
	}

	return regexp.Compile("^" + expr + "$")
}

func compileTopicRegex(expr string) (*regexp.Regexp, error) {
	// The reference configuration uses a bare .* to match all topics.
	if expr == ".*" || isDelimitedRegex(expr) {
		return compileRegex(expr)
	}

	return regexp.Compile("^" + regexp.QuoteMeta(expr) + "$")
}

func isDelimitedRegex(expr string) bool {
	return len(expr) >= 2 && strings.HasPrefix(expr, "/") && strings.HasSuffix(expr, "/")
}

func compileRegexes(expr []string, compile func(string) (*regexp.Regexp, error)) ([]*regexp.Regexp, error) {
	compiledExpressions := make([]*regexp.Regexp, len(expr))
	for i, exprStr := range expr {
		expr, err := compile(exprStr)
		if err != nil {
			return nil, fmt.Errorf("failed to compile expression string '%v': %w", exprStr, err)
		}
		compiledExpressions[i] = expr
	}

	return compiledExpressions, nil
}
