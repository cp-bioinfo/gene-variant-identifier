import functools
import re
from collections.abc import Callable

INCLUDE = "include"
EXCLUDE = "exclude"
NOT = "not"
AND = "and"
OR = "or"
EQ = "eq"
NE = "ne"
GT = "gt"
LT = "lt"
GE = "ge"
LE = "le"
MATCHES = "matches"
STARTSWITH = "startswith"
ENDSWITH = "endswith"
COLUMN = "column"
NAME = "name"


def _not(rule: Callable, df):
    return ~rule(df)


def _or(df, a, b):
    return a(df) | b(df)


def _or_all(rules: list[Callable], df):
    p: Callable = functools.partial(_or, df)
    return functools.reduce(p, rules)


def _and(df, a, b):
    return a(df) & b(df)


def _and_all(rules: list[Callable], df):
    p: Callable = functools.partial(_and, df)
    return functools.reduce(p, rules)


def _ne(column, value, df):
    t = type(value)
    return df[column].astype(t) != value


def _eq(column, value, df):
    t = type(value)
    return df[column].astype(t) == value


def _gt(column, value, df):
    t = type(value)
    return df[column].astype(t) > value


def _lt(column, value, df):
    t = type(value)
    return df[column].astype(t) < value


def _ge(column, value, df):
    t = type(value)
    return df[column].astype(t) >= value


def _le(column, value, df):
    t = type(value)
    return df[column].astype(t) <= value


def _sw(column, s, df):
    return df[column].astype(str).str.startswith(s)


def _ew(column, s, df):
    return df[column].astype(str).str.endswith(s)


def _matches(column, pattern, df):
    return df[column].astype(str).str.match(pattern)


class BooleanFilterTree:
    def __init__(self, config):
        self.rules = [self.parse_rule(r) for r in config]

    def apply(self, df, inplace=False):
        if df is None or not len(df):
            return df
        current = df
        for r in self.rules:
            try:
                mask = r(current)
                if inplace:
                    current.drop(current[~mask].index, inplace=True)
                else:
                    current = current.loc[mask].copy()
            except KeyError as ke:
                raise Exception(
                    "Column in rule '" + r.__rule_name__ + "' not found in dataframe: " + ke.args[0]
                ) from ke
            if not len(current):
                return None if inplace else current
        return None if inplace else current

    def parse_rule(self, r):
        if INCLUDE in r:
            rule_lambda = self._parse_rule(r[INCLUDE])
        elif EXCLUDE in r:
            rule_lambda = functools.partial(_not, self._parse_rule(r[EXCLUDE]))
        else:
            raise Exception(f"Only {INCLUDE} and {EXCLUDE} allowed as top-level rules")

        rule_lambda.__rule_name__ = r[NAME]
        return rule_lambda

    def _parse_rule(self, rule):
        if NOT in rule:
            return functools.partial(_not, self._parse_rule(rule[NOT]))
        if OR in rule:
            rules = [self._parse_rule(r) for r in rule[OR]]
            if len(rules) == 1:
                return rules[0]
            return functools.partial(_or_all, rules)
        if AND in rule:
            rules = [self._parse_rule(r) for r in rule[AND]]
            if len(rules) == 1:
                return rules[0]
            return functools.partial(_and_all, rules)

        column = rule[COLUMN]
        if EQ in rule:
            return functools.partial(_eq, column, rule[EQ])
        if NE in rule:
            return functools.partial(_ne, column, rule[NE])
        if GT in rule:
            return functools.partial(_gt, column, rule[GT])
        if LT in rule:
            return functools.partial(_lt, column, rule[LT])
        if GE in rule:
            return functools.partial(_ge, column, rule[GE])
        if LE in rule:
            return functools.partial(_le, column, rule[LE])
        if STARTSWITH in rule:
            return functools.partial(_sw, column, rule[STARTSWITH])
        if ENDSWITH in rule:
            return functools.partial(_ew, column, rule[ENDSWITH])
        if MATCHES in rule:
            return functools.partial(_matches, column, re.compile(rule[MATCHES]))
        raise Exception("Unknown rule: " + str(rule))
