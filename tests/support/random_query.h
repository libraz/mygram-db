/**
 * @file random_query.h
 * @brief Random search expressions and texts, and which texts an expression matches
 *
 * An expression matches by plain substring, with no n-grams involved, so a test can
 * compare a search against it. Texts and terms come from a small alphabet that mixes
 * ASCII, kana and ideographs, so they meet often.
 */

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <random>
#include <string>
#include <utility>
#include <vector>

namespace mygramdb::testing {

class RandomSource {
 public:
  explicit RandomSource(uint32_t seed) : rng_(seed) {}

  /// A number in [0, bound). Avoids the standard distributions, whose results differ by library.
  size_t Below(size_t bound) { return rng_() % bound; }
  int Between(int low, int high) { return low + static_cast<int>(Below(static_cast<size_t>(high - low) + 1)); }
  bool OneIn(size_t chances) { return Below(chances) == 0; }

  template <typename T>
  const T& Of(const std::vector<T>& choices) {
    return choices[Below(choices.size())];
  }

 private:
  std::mt19937 rng_;
};

/// How many seeds to run: @p variable from the environment, or @p fallback.
inline uint32_t SeedCount(const char* variable, uint32_t fallback) {
  const char* requested = std::getenv(variable);
  return requested == nullptr ? fallback : static_cast<uint32_t>(std::strtoul(requested, nullptr, 10));
}

inline std::string RandomWord(RandomSource& random, int shortest, int longest) {
  static const std::vector<std::string> kCharacters = {"a", "b", "a", "b", "c", "猫", "犬", "カ", "ガ", "1"};
  std::string word;
  for (int left = random.Between(shortest, longest); left > 0; --left) {
    word += random.Of(kCharacters);
  }
  return word;
}

/// Up to four words; may be empty.
inline std::string RandomText(RandomSource& random) {
  std::string text;
  for (int left = random.Between(0, 4); left > 0; --left) {
    text += (text.empty() ? "" : " ") + RandomWord(random, 1, 6);
  }
  return text;
}

struct Expression {
  enum class Kind { kTerm, kAnd, kOr, kNot };

  Kind kind = Kind::kTerm;
  std::string term;
  std::vector<Expression> children;

  /// The value of this expression when @p holds(term, negated) decides each term; negated = under a NOT.
  template <typename Holds>
  [[nodiscard]] bool Evaluate(const Holds& holds, bool negated = false) const {
    const auto evaluate = [&](const Expression& child) { return child.Evaluate(holds, negated); };
    switch (kind) {
      case Kind::kTerm:
        return holds(term, negated);
      case Kind::kNot:
        return !children.front().Evaluate(holds, /*negated=*/true);
      case Kind::kAnd:
        return std::all_of(children.begin(), children.end(), evaluate);
      case Kind::kOr:
        return std::any_of(children.begin(), children.end(), evaluate);
    }
    return false;
  }

  /// Whether @p text contains the terms as this expression asks.
  [[nodiscard]] bool Matches(const std::string& text) const {
    return Evaluate([&](const std::string& wanted, bool) { return text.find(wanted) != std::string::npos; });
  }

  template <typename Visit>
  void ForEachTerm(const Visit& visit) {
    if (kind == Kind::kTerm) {
      visit(term);
    }
    for (auto& child : children) {
      child.ForEachTerm(visit);
    }
  }

  [[nodiscard]] bool HasNot() const {
    return kind == Kind::kNot ||
           std::any_of(children.begin(), children.end(), [](const Expression& child) { return child.HasNot(); });
  }
};

inline Expression RandomExpression(RandomSource& random, int depth) {
  Expression expression;
  const size_t choice = depth <= 0 ? 0 : random.Below(6);
  if (choice <= 1) {
    expression.term = RandomWord(random, 1, 4);
    return expression;
  }
  expression.kind = choice <= 3 ? Expression::Kind::kAnd : choice == 4 ? Expression::Kind::kOr : Expression::Kind::kNot;
  for (int left = expression.kind == Expression::Kind::kNot ? 1 : random.Between(2, 3); left > 0; --left) {
    expression.children.push_back(RandomExpression(random, depth - 1));
  }
  return expression;
}

/// The expression as query text, with some terms quoted and some parentheses that are not needed.
inline std::string Render(const Expression& expression, RandomSource& random, int enclosing_precedence = 0) {
  int precedence = 3;
  std::string text;
  switch (expression.kind) {
    case Expression::Kind::kTerm:
      text = random.OneIn(6) ? "\"" + expression.term + "\"" : expression.term;
      break;
    case Expression::Kind::kNot:
      precedence = 2;
      text = "NOT " + Render(expression.children.front(), random, precedence);
      break;
    case Expression::Kind::kAnd:
    case Expression::Kind::kOr: {
      const bool is_and = expression.kind == Expression::Kind::kAnd;
      precedence = is_and ? 1 : 0;
      for (const auto& child : expression.children) {
        text += text.empty() ? "" : (is_and ? " AND " : " OR ");
        text += Render(child, random, precedence);
      }
      break;
    }
  }
  return precedence < enclosing_precedence || random.OneIn(8) ? "(" + text + ")" : text;
}

}  // namespace mygramdb::testing
