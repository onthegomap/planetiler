package com.onthegomap.planetiler.custommap;

import com.onthegomap.planetiler.custommap.expression.BooleanExpressionScript;
import com.onthegomap.planetiler.expression.Expression;
import com.onthegomap.planetiler.reader.WithTags;
import com.onthegomap.planetiler.reader.osm.OsmReader;
import java.util.List;

/**
 * A boolean {@link Expression} parsed from an {@code __in_relation__} filter that matches OSM elements that are members
 * of a relation where {@code memberTest} matches the relation's tags and the element's {@code role} in it.
 *
 * @param memberTest   test on a {@link Contexts.ProcessRelation} with the membership's role
 * @param relationTest {@code memberTest} with every role test (including scripts that read it) assumed to match, so
 *                     that pass 1 can tell which relations may be needed before roles are known
 */
public record InRelation(Expression memberTest, Expression relationTest) implements Expression {

  /** Returns a new filter that matches memberships where {@code test} matches. */
  public static InRelation of(Expression test) {
    // Simplify up front so this filter stays equal to the copy registered in Contexts.Root#inRelationFilters()
    // when the expression around it gets simplified.
    var memberTest = test.simplify();
    // for the filter that decides which relations we need to keep, ignore anything that can't be known until member match
    var relationTest = memberTest.ignore(e -> switch (e) {
      case Expression.MatchAny any -> Contexts.ProcessRelation.ROLE_KEY.equals(any.field());
      case Expression.MatchField(var field) -> Contexts.ProcessRelation.ROLE_KEY.equals(field);
      case BooleanExpressionScript<?> script -> Contexts.ProcessRelation.usesRole(script.expressionText());
      default -> false;
    }).simplify();
    return new InRelation(memberTest, relationTest);
  }

  /** Returns true if {@code member} is a membership that matches this filter. */
  public boolean accepts(OsmReader.RelationMember<MatchedRelation> member, Contexts.Root root) {
    var relation = member.relation();
    return relation.filters().contains(this) &&
      memberTest.evaluate(new Contexts.ProcessRelation(root, relation.id(), relation.tags(), member.role()));
  }

  @Override
  public boolean evaluate(WithTags input, List<String> matchKeys) {
    if (input instanceof Contexts.FeatureContext context) {
      for (var member : context.feature().relationInfo(MatchedRelation.class)) {
        if (accepts(member, context.root())) {
          return true;
        }
      }
    }
    return false;
  }

  @Override
  public String generateJavaCode() {
    return "inRelation(" + memberTest.generateJavaCode() + ")";
  }
}
