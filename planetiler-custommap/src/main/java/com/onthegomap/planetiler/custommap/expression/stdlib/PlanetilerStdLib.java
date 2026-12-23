package com.onthegomap.planetiler.custommap.expression.stdlib;

import static org.projectnessie.cel.checker.Decls.newOverload;

import com.google.api.expr.v1alpha1.Expr;
import com.google.api.expr.v1alpha1.Type;
import com.onthegomap.planetiler.geo.GeometryException;
import com.onthegomap.planetiler.geo.Unit;
import com.onthegomap.planetiler.geo.WithGeometry;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.DoubleBinaryOperator;
import java.util.function.LongBinaryOperator;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.projectnessie.cel.EnvOption;
import org.projectnessie.cel.checker.Decls;
import org.projectnessie.cel.common.types.BoolT;
import org.projectnessie.cel.common.types.DoubleT;
import org.projectnessie.cel.common.types.Err;
import org.projectnessie.cel.common.types.IntT;
import org.projectnessie.cel.common.types.ListT;
import org.projectnessie.cel.common.types.NullT;
import org.projectnessie.cel.common.types.StringT;
import org.projectnessie.cel.common.types.pb.DefaultTypeAdapter;
import org.projectnessie.cel.common.types.ref.Val;
import org.projectnessie.cel.common.types.traits.Comparer;
import org.projectnessie.cel.common.types.traits.Lister;
import org.projectnessie.cel.common.types.traits.Mapper;
import org.projectnessie.cel.interpreter.functions.Overload;
import org.projectnessie.cel.parser.ExprHelper;
import org.projectnessie.cel.parser.Macro;

/**
 * Built-in functions to expose to all dynamic expression used in planetiler configs.
 */
public class PlanetilerStdLib extends PlanetilerLib {
  private static final int VARARG_LIMIT = 32;
  private static final String SORT_BY_KEYS = "@sortByAssociatedKeys";
  private static final String SORT_BY_INPUT = "@sortByInput";
  private static final Macro MAP_MACRO = Macro.AllMacros.stream()
    .filter(macro -> macro.function().equals("map") && macro.argCount() == 2)
    .findFirst()
    .orElseThrow();
  private static final Type T = Decls.newTypeParamType("T");
  private static final Type K = Decls.newTypeParamType("K");
  private static final Type V = Decls.newTypeParamType("V");

  public PlanetilerStdLib() {
    super(List.of(
      // coalesce(a, b, c...) -> first non-null value
      new BuiltInFunction(
        Decls.newFunction("coalesce",
          IntStream.range(0, VARARG_LIMIT)
            .mapToObj(
              i -> newOverload("coalesce_" + i, IntStream.range(0, i).mapToObj(d -> Decls.Any).toList(), Decls.Any))
            .toList()
        ),
        Overload.overload("coalesce",
          null,
          null,
          (a, b) -> a == null || a instanceof NullT ? b : a,
          args -> {
            for (var arg : args) {
              if (!(arg instanceof NullT)) {
                return arg;
              }
            }
            return NullT.NullValue;
          })
      ),

      // nullif(a, b) -> null if a == b, otherwise a
      new BuiltInFunction(
        Decls.newFunction("nullif",
          Decls.newParameterizedOverload("nullif", List.of(T, T), T, List.of("T"))
        ),
        Overload.binary("nullif", (a, b) -> Objects.equals(a, b) ? NullT.NullValue : a)
      ),

      // string.replaceRegex(regex, replacement) -> replaces all matches for regex in string with replacement
      new BuiltInFunction(
        Decls.newFunction("replaceRegex",
          Decls.newInstanceOverload("replaceRegex", List.of(Decls.String, Decls.String, Decls.String), Decls.String)
        ),
        Overload.function("replaceRegex", values -> {
          try {
            String string = ((String) values[0].value());
            String regexp = ((String) values[1].value());
            String replace = ((String) values[2].value());
            return StringT.stringOf(string.replaceAll(regexp, replace));
          } catch (RuntimeException e) {
            return Err.newErr(e, "%s", e.getMessage());
          }
        })
      ),

      // map.has(key) -> true if key is present in map
      // map.has(key, value...) true if the value for key is in the list of values provided
      new BuiltInFunction(
        Decls.newFunction("has",
          IntStream.range(0, VARARG_LIMIT)
            .mapToObj(
              i -> Decls.newParameterizedInstanceOverload("map_has_" + i, Stream.concat(
                Stream.of(Decls.newMapType(K, V), K),
                IntStream.range(0, i).mapToObj(n -> V)
              ).toList(), Decls.Bool, List.of("K", "V"))
            ).toList()
        ),
        Overload.overload("has",
          null,
          null,
          (map, key) -> {
            try {
              return getFromMap(map, key) != null ? BoolT.True : BoolT.False;
            } catch (RuntimeException e) {
              return Err.newErr(e, "%s", e.getMessage());
            }
          },
          args -> {
            try {
              Val elem = getFromMap(args[0], args[1]);
              if (elem == null) {
                return BoolT.False;
              }
              for (int i = 2; i < args.length; i++) {
                if (args[i].equals(elem)) {
                  return BoolT.True;
                }
              }
              return BoolT.False;
            } catch (RuntimeException e) {
              return Err.newErr(e, "%s", e.getMessage());
            }
          })
      ),

      // map.get(key) -> the value for key, or null if missing
      new BuiltInFunction(
        Decls.newFunction("get",
          Decls.newParameterizedInstanceOverload("get", List.of(Decls.newMapType(K, V), K), V, List.of("K", "V"))),
        Overload.binary("get", (map, key) -> {
          try {
            var value = getFromMap(map, key);
            return value == null ? NullT.NullValue : value;
          } catch (RuntimeException e) {
            return Err.newErr(e, "%s", e.getMessage());
          }
        })
      ),

      // map.getOrDefault(key, default) -> the value for key, or default if missing
      new BuiltInFunction(
        Decls.newFunction("getOrDefault",
          Decls.newParameterizedInstanceOverload("getOrDefault", List.of(Decls.newMapType(K, V), K, V), V,
            List.of("K", "V"))),
        Overload.function("getOrDefault", args -> {
          try {
            var value = getFromMap(args[0], args[1]);
            return value == null ? args[2] : value;
          } catch (RuntimeException e) {
            return Err.newErr(e, "%s", e.getMessage());
          }
        })
      ),

      // map.getOrKeep(key) -> the value for key, or the key itself if missing
      new BuiltInFunction(
        Decls.newFunction("getOrKeep",
          Decls.newParameterizedInstanceOverload("getOrKeep", List.of(Decls.newMapType(K, V), K), V,
            List.of("K", "V"))),
        Overload.binary("getOrKeep", (map, key) -> {
          try {
            var value = getFromMap(map, key);
            return value == null ? key: value;
          } catch (RuntimeException e) {
            return Err.newErr(e, "%s", e.getMessage());
          }
        })
      ),

      // min(list) -> the minimum value from the list, or null if empty
      new BuiltInFunction(
        Decls.newFunction("min",
          Decls.newOverload("min_int", List.of(Decls.newListType(Decls.Int)), Decls.Int),
          Decls.newOverload("min_double", List.of(Decls.newListType(Decls.Double)), Decls.Double)
        ),
        Overload.unary("min", list -> reduceNumeric(list, Math::min, Math::min))
      ),

      // max(list) -> the maximum value from the list, or null if empty
      new BuiltInFunction(
        Decls.newFunction("max",
          Decls.newOverload("max_int", List.of(Decls.newListType(Decls.Int)), Decls.Int),
          Decls.newOverload("max_double", List.of(Decls.newListType(Decls.Double)), Decls.Double)
        ),
        Overload.unary("max", list -> reduceNumeric(list, Math::max, Math::max))
      ),

      // list.distinct() -> the list without repeated values, keeping the first of each
      new BuiltInFunction(
        Decls.newFunction("distinct",
          Decls.newParameterizedInstanceOverload("distinct", List.of(Decls.newListType(T)), Decls.newListType(T),
            List.of("T"))
        ),
        Overload.unary("distinct", list -> distinct((Lister) list))
      ),

      // list.sort() -> the list in ascending order
      new BuiltInFunction(
        Decls.newFunction("sort",
          Decls.newParameterizedInstanceOverload("sort", List.of(Decls.newListType(T)), Decls.newListType(T),
            List.of("T"))
        ),
        Overload.unary("sort", list -> sort((Lister) list, (Lister) list, "elements of list for sort()"))
      ),

      // list.sortBy(x, key) -> the list in ascending order of key, which the sortBy macro expands into this function
      new BuiltInFunction(
        Decls.newFunction(SORT_BY_KEYS,
          Decls.newParameterizedOverload(SORT_BY_KEYS, List.of(Decls.newListType(T), Decls.newListType(K)),
            Decls.newListType(T), List.of("T", "K"))
        ),
        Overload.binary(SORT_BY_KEYS, (list, keys) -> sort((Lister) list, (Lister) keys, "keys for sortBy()"))
      ),

      // list.reverse() -> the list in reverse order
      new BuiltInFunction(
        Decls.newFunction("reverse",
          Decls.newParameterizedInstanceOverload("reverse", List.of(Decls.newListType(T)), Decls.newListType(T),
            List.of("T"))
        ),
        Overload.unary("reverse", list -> reverse((Lister) list))
      ),

      // list.flatten() -> the list with each nested list replaced by its elements
      // list.flatten(depth) -> the same for depth levels of nesting
      new BuiltInFunction(
        Decls.newFunction("flatten",
          Decls.newInstanceOverload("flatten", List.of(Decls.newListType(Decls.Dyn)), Decls.newListType(Decls.Dyn)),
          Decls.newInstanceOverload("flatten_depth", List.of(Decls.newListType(Decls.Dyn), Decls.Int),
            Decls.newListType(Decls.Dyn))
        ),
        Overload.overload("flatten", null,
          list -> flatten((Lister) list, 1),
          (list, depth) -> flatten((Lister) list, depth.intValue()),
          null)
      ),

      // list.slice(start, end) -> the elements from index start up to, but not including, index end
      new BuiltInFunction(
        Decls.newFunction("slice",
          Decls.newParameterizedInstanceOverload("slice", List.of(Decls.newListType(T), Decls.Int, Decls.Int),
            Decls.newListType(T), List.of("T"))
        ),
        Overload.function("slice", args -> slice((Lister) args[0], args[1].intValue(), args[2].intValue()))
      ),

      // list.first() -> the first element, or null if the list is empty
      new BuiltInFunction(
        Decls.newFunction("first",
          Decls.newParameterizedInstanceOverload("first", List.of(Decls.newListType(T)), T, List.of("T"))
        ),
        Overload.unary("first", list -> elementOrNull((Lister) list, 0))
      ),

      // list.last() -> the last element, or null if the list is empty
      new BuiltInFunction(
        Decls.newFunction("last",
          Decls.newParameterizedInstanceOverload("last", List.of(Decls.newListType(T)), T, List.of("T"))
        ),
        Overload.unary("last", list -> elementOrNull((Lister) list, ((Lister) list).size().intValue() - 1))
      ),

      // lists.range(n) -> the list of integers from 0 to n - 1
      new BuiltInFunction(
        Decls.newFunction("lists.range",
          Decls.newOverload("lists.range", List.of(Decls.Int), Decls.newListType(Decls.Int))
        ),
        Overload.unary("lists.range", n -> listOf(LongStream.range(0, n.intValue()).mapToObj(IntT::intOf)))
      ),

      new BuiltInFunction(
        Decls.newFunction("area",
          Decls.newInstanceOverload("area", List.of(GeometryVal.PROTO_TYPE, Decls.String), Decls.Double)
        ),
        Overload.binary("area",
          (a, b) -> DoubleT
            .doubleOf(a.convertToNative(WithGeometry.class).area(Unit.Area.from(b.convertToNative(String.class)))))
      ),

      new BuiltInFunction(
        Decls.newFunction("length",
          Decls.newInstanceOverload("length", List.of(GeometryVal.PROTO_TYPE, Decls.String), Decls.Double)
        ),
        Overload.binary("length",
          (a, b) -> DoubleT
            .doubleOf(a.convertToNative(WithGeometry.class).length(Unit.Length.from(b.convertToNative(String.class)))))
      ),

      new BuiltInFunction(
        Decls.newFunction("point_along_line",
          Decls.newInstanceOverload("point_along_line_double", List.of(GeometryVal.PROTO_TYPE, Decls.Double),
            GeometryVal.PROTO_TYPE),
          Decls.newInstanceOverload("point_along_line_int", List.of(GeometryVal.PROTO_TYPE, Decls.Int),
            GeometryVal.PROTO_TYPE)
        ),
        Overload.binary("point_along_line",
          (a, b) -> {
            try {
              return GeometryVal.fromWorldGeom(a.convertToNative(WithGeometry.class).pointAlongLine(b.doubleValue()));
            } catch (GeometryException e) {
              return Err.newErr(e, "Unable to compute point_along_line(%d)", b.doubleValue());
            }
          })
      ),

      new BuiltInFunction(
        Decls.newFunction("innermost_point",
          Decls.newInstanceOverload("innermost_point_double", List.of(GeometryVal.PROTO_TYPE, Decls.Double),
            GeometryVal.PROTO_TYPE),
          Decls.newInstanceOverload("innermost_point_int", List.of(GeometryVal.PROTO_TYPE, Decls.Int),
            GeometryVal.PROTO_TYPE)
        ),
        Overload.binary("innermost_point",
          (a, b) -> {
            try {
              return GeometryVal.fromWorldGeom(a.convertToNative(WithGeometry.class).innermostPoint(b.doubleValue()));
            } catch (GeometryException e) {
              return Err.newErr(e, "Unable to compute innermost_point(%d)", b.doubleValue());
            }
          })
      ),

      new BuiltInFunction(
        Decls.newFunction("partial_line",
          Decls.newInstanceOverload("partial_line_double_double",
            List.of(GeometryVal.PROTO_TYPE, Decls.Double, Decls.Double),
            GeometryVal.PROTO_TYPE),
          Decls.newInstanceOverload("partial_line_double_int", List.of(GeometryVal.PROTO_TYPE, Decls.Double, Decls.Int),
            GeometryVal.PROTO_TYPE),
          Decls.newInstanceOverload("partial_line_int_double", List.of(GeometryVal.PROTO_TYPE, Decls.Int, Decls.Double),
            GeometryVal.PROTO_TYPE),
          Decls.newInstanceOverload("partial_line_int_int", List.of(GeometryVal.PROTO_TYPE, Decls.Int, Decls.Int),
            GeometryVal.PROTO_TYPE)
        ),
        Overload.function("partial_line",
          (Val[] args) -> {
            Val a = args[0];
            double b = args[1].doubleValue(), c = args[2].doubleValue();
            try {
              return GeometryVal
                .fromWorldGeom(a.convertToNative(WithGeometry.class).partialLine(b, c));
            } catch (GeometryException e) {
              return Err.newErr(e, "Unable to compute partial_line(%d, %d)", b, c);
            }
          })
      )
    ));
  }

  private static Val getFromMap(Val map, Val key) {
    return map instanceof Mapper mapper ? mapper.find(key) : null;
  }

  private static Val distinct(Lister list) {
    List<Val> result = new ArrayList<>();
    for (var iterator = list.iterator(); iterator.hasNext().booleanValue();) {
      Val next = iterator.next();
      // Lists in configs are short, so comparing with everything kept so far is cheaper than hashing CEL values.
      if (result.stream().noneMatch(kept -> kept.equal(next) == BoolT.True)) {
        result.add(next);
      }
    }
    return ListT.newValArrayList(DefaultTypeAdapter.Instance, result.toArray(Val[]::new));
  }

  @Override
  public List<EnvOption> getCompileOptions() {
    List<EnvOption> options = new ArrayList<>(super.getCompileOptions());
    options.add(EnvOption.macros(Macro.newReceiverMacro("sortBy", 2, PlanetilerStdLib::expandSortBy)));
    return options;
  }

  /** Expands {@code list.sortBy(x, key)} into a sort of the list by {@code list.map(x, key)}. */
  private static Expr expandSortBy(ExprHelper helper, Expr list, List<Expr> args) {
    Expr keys = MAP_MACRO.expander().expand(helper, helper.ident(SORT_BY_INPUT), args);
    Expr sorted = helper.globalCall(SORT_BY_KEYS, helper.ident(SORT_BY_INPUT), keys);
    // a fold over an empty list only binds the list to a variable, so that the list is evaluated once
    return helper.fold("#unused", helper.newList(), SORT_BY_INPUT, list, helper.literalBool(false),
      helper.ident(SORT_BY_INPUT), sorted);
  }

  private static Val sort(Lister list, Lister keys, String what) {
    try {
      Val[] items = toArray(list);
      Val[] keyItems = toArray(keys);
      Integer[] order = IntStream.range(0, items.length).boxed().toArray(Integer[]::new);
      Arrays.sort(order, (a, b) -> compare(keyItems[a], keyItems[b]));
      return listOf(Arrays.stream(order).map(i -> items[i]));
    } catch (RuntimeException e) {
      return Err.newErr(e, "Bad %s: %s", what, e.getMessage());
    }
  }

  private static int compare(Val a, Val b) {
    if (a instanceof Comparer comparer && comparer.compare(b) instanceof IntT order) {
      return (int) order.intValue();
    }
    throw new IllegalArgumentException("%s, %s".formatted(a, b));
  }

  private static Val reverse(Lister list) {
    Val[] items = toArray(list);
    Collections.reverse(Arrays.asList(items));
    return listOf(Arrays.stream(items));
  }

  private static Val flatten(Lister list, long depth) {
    if (depth < 0) {
      return Err.newErr("Bad depth for flatten(): %s", depth);
    }
    List<Val> result = new ArrayList<>();
    flatten(list, depth, result);
    return listOf(result.stream());
  }

  private static void flatten(Lister list, long depth, List<Val> result) {
    for (Val item : toArray(list)) {
      if (depth > 0 && item instanceof Lister nested) {
        flatten(nested, depth - 1, result);
      } else {
        result.add(item);
      }
    }
  }

  private static Val slice(Lister list, long start, long end) {
    Val[] items = toArray(list);
    if (start < 0 || start > end || end > items.length) {
      return Err.newErr("Bad indexes for slice() of a list with %s elements: %s, %s", items.length, start, end);
    }
    return listOf(Arrays.stream(items, (int) start, (int) end));
  }

  private static Val elementOrNull(Lister list, long index) {
    return index < 0 || index >= list.size().intValue() ? NullT.NullValue : list.get(IntT.intOf(index));
  }

  private static Val listOf(Stream<? extends Val> items) {
    return ListT.newValArrayList(DefaultTypeAdapter.Instance, items.toArray(Val[]::new));
  }

  private static Val[] toArray(Lister list) {
    return IntStream.range(0, (int) list.size().intValue()).mapToObj(i -> list.get(IntT.intOf(i))).toArray(Val[]::new);
  }

  private static Val reduceNumeric(Val list, LongBinaryOperator intFn, DoubleBinaryOperator doubleFn) {
    try {
      var iterator = ((Lister) list).iterator();
      if (!iterator.hasNext().booleanValue()) {
        return NullT.NullValue;
      }
      var next = iterator.next();
      if (next instanceof IntT intT) {
        long acc = intT.intValue();
        while (iterator.hasNext().booleanValue()) {
          acc = intFn.applyAsLong(iterator.next().convertToNative(Long.class), acc);
        }
        return IntT.intOf(acc);
      } else if (next instanceof DoubleT doubleT) {
        double acc = doubleT.convertToNative(Double.class);
        while (iterator.hasNext().booleanValue()) {
          acc = doubleFn.applyAsDouble(iterator.next().convertToNative(Double.class), acc);
        }
        return DoubleT.doubleOf(acc);
      } else {
        return Err.newErr("Bad element of list for min(): %s", next);
      }
    } catch (RuntimeException e) {
      return Err.newErr(e, "%s", e.getMessage());
    }
  }
}
