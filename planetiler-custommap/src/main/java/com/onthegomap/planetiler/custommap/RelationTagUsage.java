package com.onthegomap.planetiler.custommap;

import com.google.api.expr.v1alpha1.Expr;
import com.onthegomap.planetiler.custommap.expression.ScriptEnvironment;
import com.onthegomap.planetiler.expression.Expression;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.projectnessie.cel.common.Source;
import org.projectnessie.cel.common.operators.Operator;
import org.projectnessie.cel.parser.Parser;

/**
 * The relation tags that a schema's expressions read, so OSM processing can keep only relation tags that are needed in
 * memory.
 * <p>
 * Every relation tag map in a script ({@code relation.tags}, {@code r.tags}, ...) must be read right where it appears
 * with a constant key, like {@code r.tags.name}, {@code r.tags["name:en"]} or {@code has(r.tags.ref)}. Any other use,
 * like {@code size(r.tags)}, {@code r.tags[key]} or {@code r.tags.get("ref")}, keeps every tag.
 */
final class RelationTagUsage {

  private static final Set<String> LOOP_MACROS = Set.of("all", "exists", "exists_one", "filter", "map", "sortBy");
  // Functions that can keep some tags of a relation without needing the full set of tags (sort/distinct need all)
  private static final Set<String> PICK_RELATIONS = Set.of("filter", "sortBy", "reverse", "slice");
  private static final Set<String> PICK_RELATION = Set.of("first", "last");
  private final Set<String> keys = new HashSet<>();
  private final Set<String> relationVariables = new HashSet<>();
  private boolean allKeys = false;

  /** Records the relation tags that the tag filters of {@code filter} test. */
  void addFilter(InRelation filter) {
    filter.memberTest().visit(e -> {
      switch (e) {
        case Expression.MatchAny any -> keys.add(any.field());
        case Expression.MatchField(var field) -> keys.add(field);
        default -> {
          // scripts get recorded when they are parsed, and nothing else reads relation tags
        }
      }
    });
  }

  /** Returns the entries of {@code tags} that expressions may read, which is all of them when that isn't known. */
  public Map<String, Object> keepUsed(Map<String, Object> tags) {
    // Map.copyOf stores the tags in one array, which takes less memory than the reader's HashMap.
    if (allKeys) {
      return Map.copyOf(tags);
    }
    Map<String, Object> result = HashMap.newHashMap(keys.size());
    for (String key : keys) {
      Object value = tags.get(key);
      if (value != null) {
        result.put(key, value);
      }
    }
    return Map.copyOf(result);
  }

  /** Records the relation tags that {@code script} reads, if {@code environment} gives it access to relations. */
  public void addScript(String script, ScriptEnvironment<?> environment) {
    if (environment.containsVariable(Contexts.FeaturePostMatch.FEATURE_RELATIONS) ||
      environment.containsVariable(Contexts.ProcessRelation.RELATION_TAGS)) {
      // Without macros, has(r.tags.x) stays a call on r.tags.x instead of expanding into a presence test.
      var parsed = Parser.parseWithMacros(Source.newTextSource(script), List.of());
      if (parsed.hasErrors()) {
        allKeys = true;
      } else {
        relationVariables.clear();
        visit(parsed.getExpr(), null);
      }
    }
  }

  // Every field name and string constant in the script counts as a key, which keeps a few extra tags but never misses
  // one, so only the places that could hand out a whole relation or tag map need to be checked.
  private void visit(Expr expr, Expr parent) {
    var kind = kindOf(expr);
    if (kind != Kind.OTHER && !readsPartOf(kind, expr, parent)) {
      allKeys = true;
    }
    switch (expr.getExprKindCase()) {
      case CONST_EXPR -> {
        if (expr.getConstExpr().hasStringValue()) {
          keys.add(expr.getConstExpr().getStringValue());
        }
      }
      case SELECT_EXPR -> {
        keys.add(expr.getSelectExpr().getField());
        visit(expr.getSelectExpr().getOperand(), expr);
      }
      case CALL_EXPR -> {
        var call = expr.getCallExpr();
        var args = call.getArgsList();
        if (call.hasTarget()) {
          visit(call.getTarget(), expr);
          if (LOOP_MACROS.contains(call.getFunction()) && kindOf(call.getTarget()) == Kind.RELATIONS &&
            args.size() > 1 && args.getFirst().hasIdentExpr()) {
            // The loop variable is a declaration, not a use. Shadowing names only makes kindOf match too much.
            relationVariables.add(args.getFirst().getIdentExpr().getName());
            args = args.subList(1, args.size());
          }
        }
        args.forEach(arg -> visit(arg, expr));
      }
      case LIST_EXPR -> expr.getListExpr().getElementsList().forEach(e -> visit(e, expr));
      case STRUCT_EXPR -> expr.getStructExpr().getEntriesList().forEach(entry -> {
        visit(entry.getMapKey(), expr);
        visit(entry.getValue(), expr);
      });
      default -> {
        // identifiers
      }
    }
  }

  private enum Kind {
    // feature.relations, or some of them like feature.relations.filter(...)
    RELATIONS,
    // a loop variable over relations, relations[i] or relations.first()
    RELATION,
    // x.tags for anything except feature.tags: relation.tags, r.tags, feature.relations[0].tags, ...
    TAGS,
    OTHER
  }

  private Kind kindOf(Expr expr) {
    if (expr.hasIdentExpr()) {
      return relationVariables.contains(expr.getIdentExpr().getName()) ? Kind.RELATION : Kind.OTHER;
    } else if (expr.hasSelectExpr()) {
      var select = expr.getSelectExpr();
      boolean onFeature = select.getOperand().hasIdentExpr() &&
        select.getOperand().getIdentExpr().getName().equals("feature");
      return switch (select.getField()) {
        case "relations" -> onFeature ? Kind.RELATIONS : Kind.OTHER;
        case "tags" -> onFeature ? Kind.OTHER : Kind.TAGS;
        default -> Kind.OTHER;
      };
    } else if (expr.hasCallExpr()) {
      var call = expr.getCallExpr();
      String function = call.getFunction();
      if (call.hasTarget() && kindOf(call.getTarget()) == Kind.RELATIONS) {
        if (PICK_RELATIONS.contains(function)) {
          return Kind.RELATIONS;
        } else if (PICK_RELATION.contains(function)) {
          return Kind.RELATION;
        }
      } else if (function.equals(Operator.Index.id) && kindOf(call.getArgs(0)) == Kind.RELATIONS) {
        return Kind.RELATION;
      }
    }
    return Kind.OTHER;
  }

  // x.field, relations.map(r, ...), relations.first(), relations.size(), size(relations), relations[i] or tags["key"]
  private static boolean readsPartOf(Kind kind, Expr expr, Expr parent) {
    if (parent == null) {
      return false;
    } else if (parent.hasSelectExpr()) {
      return true;
    }
    var call = parent.getCallExpr();
    String function = call.getFunction();
    if (call.getTarget() == expr) {
      return kind == Kind.RELATIONS && (function.equals("size") || LOOP_MACROS.contains(function) ||
        PICK_RELATIONS.contains(function) || PICK_RELATION.contains(function));
    } else if (call.getArgsCount() == 0 || call.getArgs(0) != expr) {
      return false;
    }
    return switch (kind) {
      case RELATIONS -> function.equals("size") || function.equals(Operator.Index.id);
      case TAGS -> function.equals(Operator.Index.id) && call.getArgs(1).getConstExpr().hasStringValue();
      default -> false;
    };
  }
}
