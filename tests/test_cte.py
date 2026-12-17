import pickle
from unittest.mock import patch

import pytest
import django
from django.db.models import IntegerField, Q, TextField
from django.db.models.aggregates import Count, Max, Min, Sum
from django.db.models.expressions import (
    Exists, ExpressionWrapper, F, OuterRef, Subquery,
)
from django.db.models.deletion import Collector
from django.db.models.sql.constants import LOUTER
from django.db.utils import OperationalError, ProgrammingError
from django.test import TestCase

from django_cte import CTE, with_cte

from .models import Order, Region, User, WithDBColumn

int_field = IntegerField()
text_field = TextField()


class TestCTE(TestCase):

    def test_simple_cte_query(self):
        cte = CTE(
            Order.objects
            .values("region_id")
            .annotate(total=Sum("amount"))
        )

        orders = with_cte(
            # WITH cte ...
            cte,

            # SELECT ... FROM orders
            # INNER JOIN cte ON orders.region_id = cte.region_id
            select=cte.join(Order, region=cte.col.region_id),
        ).annotate(region_total=cte.col.total)
        print(orders.query)

        data = sorted((o.amount, o.region_id, o.region_total) for o in orders)
        self.assertEqual(data, [
            (1, 'moon', 6),
            (2, 'moon', 6),
            (3, 'moon', 6),
            (10, 'mercury', 33),
            (10, 'proxima centauri b', 33),
            (11, 'mercury', 33),
            (11, 'proxima centauri b', 33),
            (12, 'mercury', 33),
            (12, 'proxima centauri b', 33),
            (20, 'venus', 86),
            (21, 'venus', 86),
            (22, 'venus', 86),
            (23, 'venus', 86),
            (30, 'earth', 126),
            (31, 'earth', 126),
            (32, 'earth', 126),
            (33, 'earth', 126),
            (40, 'mars', 123),
            (41, 'mars', 123),
            (42, 'mars', 123),
            (1000, 'sun', 1000),
            (2000, 'proxima centauri', 2000),
        ])

    def test_cte_name_escape(self):
        totals = CTE(
            Order.objects
            .filter(region__parent="sun")
            .values("region_id")
            .annotate(total=Sum("amount")),
            name="mixedCaseCTEName"
        )
        orders = with_cte(
            totals,
            select=totals.join(Order, region=totals.col.region_id)
            .annotate(region_total=totals.col.total)
            .order_by("amount")
        )
        self.assertTrue(
            str(orders.query).startswith('WITH RECURSIVE "mixedCaseCTEName"'))

    def test_cte_queryset(self):
        sub_totals = CTE(
            Order.objects
            .values(region_parent=F("region__parent_id"))
            .annotate(total=Sum("amount")),
        )
        regions = with_cte(
            sub_totals,
            select=Region.objects.annotate(
                child_regions_total=Subquery(
                    sub_totals.queryset()
                    .filter(region_parent=OuterRef("name"))
                    .values("total"),
                ),
            )
            .order_by("name")
        )
        print(regions.query)

        data = [(r.name, r.child_regions_total) for r in regions]
        self.assertEqual(data, [
            ("bernard's star", None),
            ('deimos', None),
            ('earth', 6),
            ('mars', None),
            ('mercury', None),
            ('moon', None),
            ('phobos', None),
            ('proxima centauri', 33),
            ('proxima centauri b', None),
            ('sun', 368),
            ('venus', None)
        ])

    def test_cte_queryset_with_model_result(self):
        cte = CTE(
            Order.objects
            .annotate(region_parent=F("region__parent_id")),
        )
        orders = with_cte(
            cte,         # WITH cte AS (...)
            select=cte,  # SELECT ... FROM cte
        )
        print(orders.query)

        data = sorted(
            (x.region_id, x.amount, x.region_parent) for x in orders)[:5]
        self.assertEqual(data, [
            ("earth", 30, "sun"),
            ("earth", 31, "sun"),
            ("earth", 32, "sun"),
            ("earth", 33, "sun"),
            ("mars", 40, "sun"),
        ])
        self.assertTrue(
            all(isinstance(x, Order) for x in orders),
            repr([x for x in orders]),
        )

    def test_cte_queryset_with_join(self):
        cte = CTE(
            Order.objects
            .annotate(region_parent=F("region__parent_id")),
        )
        orders = with_cte(
            cte,
            select=cte.queryset()
            .annotate(parent=F("region__parent_id"))
            .order_by("region_id", "amount")
        )
        print(orders.query)

        data = [(x.region_id, x.region_parent, x.parent) for x in orders][:5]
        self.assertEqual(data, [
            ("earth", "sun", "sun"),
            ("earth", "sun", "sun"),
            ("earth", "sun", "sun"),
            ("earth", "sun", "sun"),
            ("mars", "sun", "sun"),
        ])

    def test_cte_queryset_with_values_result(self):
        cte = CTE(
            Order.objects
            .values(
                "region_id",
                region_parent=F("region__parent_id"),
            )
            .distinct()
        )
        values = with_cte(cte, select=cte).filter(region_parent__isnull=False)
        print(values.query)

        def key(item):
            return item["region_parent"], item["region_id"]

        data = sorted(values, key=key)[:5]
        self.assertEqual(data, [
            {'region_id': 'moon', 'region_parent': 'earth'},
            {
                'region_id': 'proxima centauri b',
                'region_parent': 'proxima centauri',
            },
            {'region_id': 'earth', 'region_parent': 'sun'},
            {'region_id': 'mars', 'region_parent': 'sun'},
            {'region_id': 'mercury', 'region_parent': 'sun'},
        ])

    def test_named_simple_ctes(self):
        totals = CTE(
            Order.objects
            .filter(region__parent="sun")
            .values("region_id")
            .annotate(total=Sum("amount")),
            name="totals",
        )
        region_count = CTE(
            Region.objects
            .filter(parent="sun")
            .values("parent_id")
            .annotate(num=Count("name")),
            name="region_count",
        )
        orders = with_cte(
            totals,
            region_count,
            select=region_count.join(
                totals.join(Order, region=totals.col.region_id),
                region__parent=region_count.col.parent_id
            )
            .annotate(region_total=totals.col.total)
            .annotate(region_count=region_count.col.num)
            .order_by("amount")
        )
        print(orders.query)

        data = [(
            o.amount,
            o.region_id,
            o.region_count,
            o.region_total,
        ) for o in orders]
        self.assertEqual(data, [
            (10, 'mercury', 4, 33),
            (11, 'mercury', 4, 33),
            (12, 'mercury', 4, 33),
            (20, 'venus', 4, 86),
            (21, 'venus', 4, 86),
            (22, 'venus', 4, 86),
            (23, 'venus', 4, 86),
            (30, 'earth', 4, 126),
            (31, 'earth', 4, 126),
            (32, 'earth', 4, 126),
            (33, 'earth', 4, 126),
            (40, 'mars', 4, 123),
            (41, 'mars', 4, 123),
            (42, 'mars', 4, 123),
        ])

    def test_named_ctes(self):
        def make_root_mapping(rootmap):
            return Region.objects.filter(
                parent__isnull=True
            ).values(
                "name",
                root=F("name"),
            ).union(
                rootmap.join(Region, parent=rootmap.col.name).values(
                    "name",
                    root=rootmap.col.root,
                ),
                all=True,
            )
        rootmap = CTE.recursive(make_root_mapping, name="rootmap")

        totals = CTE(
            rootmap.join(Order, region_id=rootmap.col.name)
            .values(
                root=rootmap.col.root,
            ).annotate(
                orders_count=Count("id"),
                region_total=Sum("amount"),
            ),
            name="totals",
        )

        root_regions = with_cte(
            rootmap,
            totals,
            select=totals.join(Region, name=totals.col.root).annotate(
                # count of orders in this region and all subregions
                orders_count=totals.col.orders_count,
                # sum of order amounts in this region and all subregions
                region_total=totals.col.region_total,
            )
        )
        print(root_regions.query)

        data = sorted(
            (r.name, r.orders_count, r.region_total) for r in root_regions
        )
        self.assertEqual(data, [
            ('proxima centauri', 4, 2033),
            ('sun', 18, 1374),
        ])

    def _test_materialized_queryset(self, materialized):
        totals = CTE(
            Order.objects
            .filter(region__parent="sun")
            .values("region_id")
            .annotate(total=Sum("amount")),
            materialized=materialized
        )
        return with_cte(
            totals,
            select=totals.join(Order, region=totals.col.region_id)
            .annotate(region_total=totals.col.total)
            .order_by("amount")
        )

    def test_materialized_query(self):
        orders = self._test_materialized_queryset(materialized=True)
        self.assertTrue(
            str(orders.query).startswith(
                'WITH RECURSIVE "cte" AS MATERIALIZED'
            )
        )

    def test_not_materialized_query(self):
        orders = self._test_materialized_queryset(materialized=False)
        self.assertTrue(
            str(orders.query).startswith(
                'WITH RECURSIVE "cte" AS NOT MATERIALIZED'
            )
        )

    def test_update_cte_query(self):
        cte = CTE(
            Order.objects
            .values(region_parent=F("region__parent_id"))
            .annotate(total=Sum("amount"))
            .filter(total__isnull=False)
        )
        # not the most efficient query, but it exercises CTEUpdateQuery
        with_cte(cte, select=Order).filter(region_id__in=Subquery(
            cte.queryset()
            .filter(region_parent=OuterRef("region_id"))
            .values("region_parent")
        )).update(amount=Subquery(
            cte.queryset()
            .filter(region_parent=OuterRef("region_id"))
            .values("total")
        ))

        data = set((o.region_id, o.amount) for o in Order.objects.filter(
            region_id__in=["earth", "sun", "proxima centauri", "mars"]
        ))
        self.assertEqual(data, {
            ('earth', 6),
            ('mars', 40),
            ('mars', 41),
            ('mars', 42),
            ('proxima centauri', 33),
            ('sun', 368),
        })

    def test_update_with_subquery(self):
        # Test for issue: https://github.com/dimagi/django-cte/issues/9
        # Issue is not reproduced on sqlite3, use postgres to run.
        # To reproduce the problem it's required to have some join
        # in the select-query so the compiler will turn it into a subquery.
        # To add a join use a filter over field of related model
        orders = Order.objects.filter(region__parent_id='sun')
        orders.update(amount=0)
        data = {(order.region_id, order.amount) for order in orders}
        self.assertEqual(data, {
            ('mercury', 0),
            ('venus', 0),
            ('earth', 0),
            ('mars', 0),
        })

    @pytest.mark.xfail(
        reason="this test will not work until `QuerySet.delete` "
            "(Django method) calls `self.query.chain(sql.DeleteQuery)` "
            "instead of `sql.DeleteQuery(self.model)`",
        raises=(OperationalError, ProgrammingError),
        strict=True,
    )
    def test_delete_cte_query(self):
        # This test requires "fast" deletion. If this constraint is broken
        # the models have been modified in an incompatible way and they
        # should be adjusted until this assertion passes again.
        self.assertTrue(Collector(None).can_fast_delete(Order))

        cte = CTE(
            Order.objects
            .values(region_parent=F("region__parent_id"))
            .annotate(total=Sum("amount"))
            .filter(total__isnull=False)
        )
        with_cte(cte, select=Order).annotate(
            cte_has_order=Exists(
                cte.queryset()
                .values("total")
                .filter(region_parent=OuterRef("region_id"))
            )
        ).filter(cte_has_order=False).delete()

        data = [(o.region_id, o.amount) for o in Order.objects.all()]
        self.assertEqual(data, [
            ('sun', 1000),
            ('earth', 30),
            ('earth', 31),
            ('earth', 32),
            ('earth', 33),
            ('proxima centauri', 2000),
        ])

    def test_outerref_in_cte_query(self):
        # This query is meant to return the difference between min and max
        # order of each region, through a subquery
        min_and_max = CTE(
            Order.objects
            .filter(region=OuterRef("pk"))
            .values('region')  # This is to force group by region_id
            .annotate(
                amount_min=Min("amount"),
                amount_max=Max("amount"),
            )
            .values('amount_min', 'amount_max')
        )
        regions = (
            Region.objects
            .annotate(
                difference=Subquery(
                    with_cte(min_and_max, select=min_and_max)
                    .annotate(
                        difference=ExpressionWrapper(
                            F('amount_max') - F('amount_min'),
                            output_field=int_field,
                        ),
                    ).values('difference')[:1],
                    output_field=IntegerField()
                )
            )
            .order_by("name")
        )
        print(regions.query)

        data = [(r.name, r.difference) for r in regions]
        self.assertEqual(data, [
            ("bernard's star", None),
            ('deimos', None),
            ('earth', 3),
            ('mars', 2),
            ('mercury', 2),
            ('moon', 2),
            ('phobos', None),
            ('proxima centauri', 0),
            ('proxima centauri b', 2),
            ('sun', 0),
            ('venus', 3)
        ])

    def test_experimental_left_outer_join(self):
        totals = CTE(
            Order.objects
            .values("region_id")
            .annotate(total=Sum("amount"))
            .filter(total__gt=100)
        )
        orders = with_cte(
            totals,
            select=totals
            .join(Order, region=totals.col.region_id, _join_type=LOUTER)
            .annotate(region_total=totals.col.total)
        )
        print(orders.query)
        self.assertIn("LEFT OUTER JOIN", str(orders.query))
        self.assertNotIn("INNER JOIN", str(orders.query))

        data = sorted((o.region_id, o.amount, o.region_total) for o in orders)
        self.assertEqual(data, [
            ('earth', 30, 126),
            ('earth', 31, 126),
            ('earth', 32, 126),
            ('earth', 33, 126),
            ('mars', 40, 123),
            ('mars', 41, 123),
            ('mars', 42, 123),
            ('mercury', 10, None),
            ('mercury', 11, None),
            ('mercury', 12, None),
            ('moon', 1, None),
            ('moon', 2, None),
            ('moon', 3, None),
            ('proxima centauri', 2000, 2000),
            ('proxima centauri b', 10, None),
            ('proxima centauri b', 11, None),
            ('proxima centauri b', 12, None),
            ('sun', 1000, 1000),
            ('venus', 20, None),
            ('venus', 21, None),
            ('venus', 22, None),
            ('venus', 23, None),
        ])

    def test_non_cte_subquery(self):
        """
        Verifies that subquery annotations are handled correctly when the
        subquery model doesn't use the CTE manager, and the query results
        match expected behavior
        """
        sub_totals = CTE(
            Order.objects
            .values(region_parent=F("region__parent_id"))
            .annotate(
                total=Sum("amount"),
                # trivial subquery example testing existence of
                # a user for the order
                non_cte_subquery=Exists(
                    User.objects.filter(pk=OuterRef("user_id"))
                ),
            ),
        )
        regions = with_cte(
            sub_totals,
            select=Region.objects.annotate(
                child_regions_total=Subquery(
                    sub_totals.queryset()
                    .filter(region_parent=OuterRef("name"))
                    .values("total"),
                ),
            )
            .order_by("name")
        )
        print(regions.query)

        data = [(r.name, r.child_regions_total) for r in regions]
        self.assertEqual(data, [
            ("bernard's star", None),
            ('deimos', None),
            ('earth', 6),
            ('mars', None),
            ('mercury', None),
            ('moon', None),
            ('phobos', None),
            ('proxima centauri', 33),
            ('proxima centauri b', None),
            ('sun', 368),
            ('venus', None)
        ])

    def test_explain(self):
        """
        Verifies that using .explain() prepends the EXPLAIN clause in the
        correct position
        """

        totals = CTE(
            Order.objects
            .filter(region__parent="sun")
            .values("region_id")
            .annotate(total=Sum("amount")),
            name="totals",
        )
        region_count = CTE(
            Region.objects
            .filter(parent="sun")
            .values("parent_id")
            .annotate(num=Count("name")),
            name="region_count",
        )
        orders = with_cte(
            totals,
            region_count,
            select=region_count.join(
                totals.join(Order, region=totals.col.region_id),
                region__parent=region_count.col.parent_id
            )
            .annotate(region_total=totals.col.total)
            .annotate(region_count=region_count.col.num)
            .order_by("amount")
        )
        print(orders.query)

        self.assertIsInstance(orders.explain(), str)

    @pytest.mark.skipif(
        django.VERSION < (5, 1),
        reason="Django < 5.1 explain() crashes on an empty result set",
    )
    def test_explain_empty_result_set(self):
        """
        Verifies that .explain() does not crash when the main query's WHERE
        raises EmptyResultSet
        """
        totals = CTE(Order.objects.values("region_id"), name="totals")
        orders = with_cte(
            totals,
            select=totals.join(Order, region=totals.col.region_id)
            .filter(pk__in=[]),
        )

        self.assertEqual(orders.explain(), "")

    def test_empty_result_set_cte(self):
        """
        Verifies that the CTEQueryCompiler can handle empty result sets in the
        related CTEs
        """
        totals = CTE(
            Order.objects
            .filter(id__in=[])
            .values("region_id")
            .annotate(total=Sum("amount")),
            name="totals",
        )
        orders = with_cte(
            totals,
            select=totals.join(Order, region=totals.col.region_id)
            .annotate(region_total=totals.col.total)
            .order_by("amount")
        )

        self.assertEqual(len(orders), 0)

    def test_left_outer_join_on_empty_result_set_cte(self):
        totals = CTE(
            Order.objects
            .filter(id__in=[])
            .values("region_id")
            .annotate(total=Sum("amount")),
            name="totals",
        )
        orders = with_cte(
            totals,
            select=totals
            .join(Order, region=totals.col.region_id, _join_type=LOUTER)
            .annotate(region_total=totals.col.total)
            .order_by("amount")
        )

        self.assertEqual(len(orders), 22)

    def test_exclude_on_empty_result_set_cte(self):
        cte = CTE(Order.objects.filter(id__in=[]), name="cte")
        orders = with_cte(
            cte,
            select=Order.objects.exclude(id__in=cte.queryset().values("id")),
        )

        self.assertEqual(len(orders), 22)

    def test_exists_on_empty_result_set_cte(self):
        cte = CTE(Order.objects.filter(id__in=[]), name="cte")
        orders = with_cte(
            cte,
            select=Order.objects.annotate(
                in_cte=Exists(cte.queryset().filter(id=OuterRef("id"))),
            ),
        )

        self.assertEqual([o.in_cte for o in orders], [False] * 22)

    def test_subquery_on_empty_result_set_cte(self):
        cte = CTE(Order.objects.filter(id__in=[]), name="cte")
        orders = with_cte(
            cte,
            select=Order.objects.annotate(
                cte_amount=Subquery(
                    cte.queryset()
                    .filter(id=OuterRef("id"))
                    .values("amount")
                ),
            ),
        )

        self.assertEqual([o.cte_amount for o in orders], [None] * 22)

    def test_or_filter_on_empty_result_set_cte(self):
        cte = CTE(Order.objects.filter(id__in=[]), name="cte")
        orders = with_cte(
            cte,
            select=Order.objects.filter(
                Q(id__in=cte.queryset().values("id")) | Q(region="earth")
            ),
        )

        self.assertEqual(
            len(orders),
            Order.objects.filter(region="earth").count(),
        )
        self.assertGreater(len(orders), 0)

    def test_union_with_empty_result_set_cte(self):
        cte = CTE(Order.objects.filter(id__in=[]), name="cte")
        orders = with_cte(
            cte,
            select=cte.queryset().values_list("id"),
        ).union(Order.objects.values_list("id"))

        self.assertEqual(len(orders), 22)

    def test_empty_result_set_cte_does_not_hit_database(self):
        cte = CTE(Order.objects.filter(id__in=[]), name="cte")
        selected = with_cte(cte, select=cte.queryset())
        joined = with_cte(cte, select=cte.join(Order, id=cte.col.id))

        with self.assertNumQueries(0):
            self.assertEqual(len(selected), 0)
            self.assertEqual(len(joined), 0)

    def test_union_query_with_cte(self):
        orders = (
            Order.objects
            .filter(region__parent="sun")
            .only("region", "amount")
        )
        orders_cte = CTE(orders, name="orders_cte")
        orders_cte_queryset = orders_cte.queryset()

        earth_orders = orders_cte_queryset.filter(region="earth")
        mars_orders = orders_cte_queryset.filter(region="mars")

        earth_mars = earth_orders.union(mars_orders, all=True)
        earth_mars_cte = with_cte(
            orders_cte,
            select=earth_mars
            .order_by("region", "amount")
            .values_list("region", "amount")
        )
        print(earth_mars_cte.query)

        self.assertEqual(list(earth_mars_cte), [
            ('earth', 30),
            ('earth', 31),
            ('earth', 32),
            ('earth', 33),
            ('mars', 40),
            ('mars', 41),
            ('mars', 42),
        ])

    def test_cte_select_pk(self):
        orders = Order.objects.filter(region="earth").values("pk")
        cte = CTE(orders)
        queryset = with_cte(
            cte, select=cte.join(orders, pk=cte.col.pk)
        ).order_by("pk")
        print(queryset.query)
        self.assertEqual(list(queryset), [
            {'pk': 9},
            {'pk': 10},
            {'pk': 11},
            {'pk': 12},
        ])

    def test_django52_resolve_ref_regression(self):
        cte = CTE(
            Order.objects.annotate(
                pnt_id=F("region__parent_id"),
                region_name=F("region__name"),
            ).values(
                # important: more than one query.select field
                "region_id",
                "amount",
                # important: more than one query.annotations field
                "pnt_id",
                "region_name",
            )
        )
        qs = with_cte(
            cte,
            select=cte.queryset()
            .values(
                amt=cte.col.amount,
                pnt_id=cte.col.pnt_id,
                region_name=cte.col.region_name,
            )
            .filter(region_id="earth")
            .order_by("amount")
        )
        print(qs.query)
        self.assertEqual(list(qs), [
            {'amt': 30, 'region_name': 'earth', 'pnt_id': 'sun'},
            {'amt': 31, 'region_name': 'earth', 'pnt_id': 'sun'},
            {'amt': 32, 'region_name': 'earth', 'pnt_id': 'sun'},
            {'amt': 33, 'region_name': 'earth', 'pnt_id': 'sun'},
        ])

    def test_django52_queryset_regression(self):
        cte = CTE(Order.objects.values("id", "region_id"))
        q = cte.queryset()
        q.values("id", "region_id")  # Raises an exception before the fix

    def test_django52_ambiguous_column_names(self):
        cte = CTE(Order.objects.values("region", "amount", "user_id"))
        cte2 = CTE(User.objects.annotate(user_id=F("id")), name="cte2")
        qs = with_cte(
            cte,
            cte2,
            select=cte2.join(cte.queryset(), user_id=cte2.col.user_id)
            .annotate(user_name=cte2.col.name)
            .order_by("region", "amount")
            .values_list("region", "amount", "user_name"),
        )
        # Executing this query should not raise a
        # django.db.utils.OperationalError: ambiguous column name: user_id
        self.assertEqual(list(qs), [
            ('earth', 30, "admin"),
            ('earth', 31, "admin"),
            ('earth', 32, "admin"),
            ('earth', 33, "admin"),
            ('mars', 40, "admin"),
            ('mars', 41, "admin"),
            ('mars', 42, "admin"),
            ('mercury', 10, "admin"),
            ('mercury', 11, "admin"),
            ('mercury', 12, "admin"),
            ('moon', 1, "admin"),
            ('moon', 2, "admin"),
            ('moon', 3, "admin"),
            ('proxima centauri', 2000, "admin"),
            ('proxima centauri b', 10, "admin"),
            ('proxima centauri b', 11, "admin"),
            ('proxima centauri b', 12, "admin"),
            ('sun', 1000, "admin"),
            ('venus', 20, "admin"),
            ('venus', 21, "admin"),
            ('venus', 22, "admin"),
            ('venus', 23, "admin"),
        ])

    def test_django52_queryset_aggregates_klass_error(self):
        cte = CTE(
            Order.objects.annotate(user_name=F("user__name"))
            .values("user_name")
            .annotate(c=Count("user_name"))
            .values("user_name", "c")
        )
        qs = with_cte(cte, select=cte)
        # Executing the query should not raise TypeError: 'NoneType' object is not subscriptable
        self.assertEqual(list(qs), [{"user_name": "admin", "c": 22}])

    def test_queryset_only_and_defer(self):
        cte = CTE(Order.objects.filter(region__parent="sun"))
        qs = with_cte(cte, select=cte).order_by("id")

        only = qs.only("amount")[0]
        self.assertEqual(only.get_deferred_fields(), {"region_id", "user_id"})
        self.assertEqual(only.amount, 10)

        deferred = qs.defer("amount")[0]
        self.assertEqual(deferred.get_deferred_fields(), {"amount"})
        self.assertEqual(deferred.region_id, "mercury")

    def test_queryset_select_related(self):
        cte = CTE(Order.objects.filter(region__parent="sun"))
        qs = with_cte(cte, select=cte).select_related("user").order_by("id")

        with self.assertNumQueries(1):
            data = [(order.amount, order.user.name) for order in qs]

        amounts = [10, 11, 12, 20, 21, 22, 23, 30, 31, 32, 33, 40, 41, 42]
        self.assertEqual(data, [(amount, "admin") for amount in amounts])

    def test_unpickle_pre_v3_cached_results(self):
        # This verifies correct behavior of unpickling v2 pickle state.
        # It does not replicate the JITMixin pickle bug fixed in v5.0.0.
        def v3_getstate(self):
            return (self.query, self.name, self.materialized)

        cte = CTE(Order.objects.filter(region__parent="sun"))
        qs = with_cte(cte, select=cte).order_by("id")
        with patch.object(CTE, "__getstate__", v3_getstate):
            pickled = pickle.dumps(qs)  # evaluates qs, pickles results

        orders = pickle.loads(pickled)
        with self.assertNumQueries(0):
            self.assertEqual(orders[0].region_id, "mercury")

    def test_django52_annotate_model_field_name_after_queryset(self):
        # Select the `id` field in one CTE
        cte = CTE(Order.objects.values("id", "region", "user_id"))
        # In the next query, when querying from the CTE we reassign the `id` field
        # Previously, this would have thrown an exception
        qs = (
            with_cte(cte, select=cte)
            .annotate(id=F('user_id'))
            .values_list('id', 'region')
            .order_by('id', 'region')
            .distinct()
        )
        self.assertEqual(list(qs), [
            (1, 'earth'),
            (1, 'mars'),
            (1, 'mercury'),
            (1, 'moon'),
            (1, 'proxima centauri'),
            (1, 'proxima centauri b'),
            (1, 'sun'),
            (1, 'venus'),
        ])

    @pytest.mark.skipif(django.VERSION < (5, 2), reason="Requires Django 5.2+")
    def test_queryset_after_values_list(self):
        cte = CTE(Order.objects.values_list("region", "amount").order_by("region", "amount"))
        qs = with_cte(cte, select=cte)
        self.assertEqual(list(qs), [
            ('earth', 30),
            ('earth', 31),
            ('earth', 32),
            ('earth', 33),
            ('mars', 40),
            ('mars', 41),
            ('mars', 42),
            ('mercury', 10),
            ('mercury', 11),
            ('mercury', 12),
            ('moon', 1),
            ('moon', 2),
            ('moon', 3),
            ('proxima centauri', 2000),
            ('proxima centauri b', 10),
            ('proxima centauri b', 11),
            ('proxima centauri b', 12),
            ('sun', 1000),
            ('venus', 20),
            ('venus', 21),
            ('venus', 22),
            ('venus', 23),
        ])

    @pytest.mark.skipif(django.VERSION < (5, 2), reason="Requires Django 5.2+")
    def test_queryset_after_values_list_flat(self):
        cte = CTE(
            Order.objects.values_list("region", flat=True)
            .order_by("region")
            .distinct()
        )
        qs = with_cte(cte, select=cte)
        self.assertEqual(list(qs), [
            'earth',
            'mars',
            'mercury',
            'moon',
            'proxima centauri',
            'proxima centauri b',
            'sun',
            'venus'
        ])

    @pytest.mark.skipif(django.VERSION < (5, 2), reason="Requires Django 5.2+")
    def test_queryset_values_list_order1(self):
        cte = CTE(
            Order.objects.values("region")
            .annotate(c=Count("region"))
            .values_list("c", "region")
            .order_by("region")
        )
        qs = with_cte(cte, select=cte)
        # Ensure the column order of queried fields is the specified one: c, region
        # Before the fix, the order would have been this one: region, c
        self.assertEqual(list(qs), [
            (4, 'earth'),
            (3, 'mars'),
            (3, 'mercury'),
            (3, 'moon'),
            (1, 'proxima centauri'),
            (3, 'proxima centauri b'),
            (1, 'sun'),
            (4, 'venus'),
        ])

    @pytest.mark.skipif(django.VERSION < (5, 2), reason="Requires Django 5.2+")
    def test_queryset_values_list_order2(self):
        cte = CTE(
            Order.objects.values("region")
            .annotate(r=F("region"), c=Count("region"))
            .values_list("c", "r")
            .order_by("r")
        )
        qs = with_cte(cte, select=cte)
        # Ensure the column order of queried fields is the specified one: c, r
        # Before the fix, the order would have been this one: r, c
        self.assertEqual(list(qs), [
            (4, 'earth'),
            (3, 'mars'),
            (3, 'mercury'),
            (3, 'moon'),
            (1, 'proxima centauri'),
            (3, 'proxima centauri b'),
            (1, 'sun'),
            (4, 'venus'),
        ])

    @pytest.mark.skipif(django.VERSION < (5, 2), reason="Requires Django 5.2+")
    def test_left_outer_join_invalid_innerjoin(self):
        totals = CTE(
            Order.objects
            .values("region_id")
            .annotate(total=Sum("amount"))
        )
        # Query all regions but only show the total order amount for regions that are
        # grandchildren of "sun".
        # This requires the __parent to be joined using LEFT OUTER JOIN too.
        # Otherwise, if django did an INNER JOIN for __parent then only regions that
        # have a parent would be included in the result set.
        qs = with_cte(
            totals,
            select=totals.join(
                Region,
                parent__parent="sun",
                name=totals.col.region_id,
                _join_type=LOUTER
            ).values("name", total=totals.col.total)
            .order_by("name")
        )
        self.assertEqual(list(qs), [
            {'name': "bernard's star", 'total': None},
            {'name': 'deimos', 'total': None},
            {'name': 'earth', 'total': None},
            {'name': 'mars', 'total': None},
            {'name': 'mercury', 'total': None},
            {'name': 'moon', 'total': 6},
            {'name': 'phobos', 'total': None},
            {'name': 'proxima centauri', 'total': None},
            {'name': 'proxima centauri b', 'total': None},
            {'name': 'sun', 'total': None},
            {'name': 'venus', 'total': None}
        ])

    def test_cte_join_alias_is_quoted(self):
        # A CTE-joined queryset used as a subquery gets its alias prefix
        # bumped, so the join alias differs from the CTE name and must be
        # quoted like the column references pointing at it.
        totals = CTE(
            Order.objects
            .values("region_id")
            .annotate(total=Sum("amount"))
        )
        big_orders = with_cte(
            totals,
            select=totals.join(Order, region=totals.col.region_id),
        ).annotate(region_total=totals.col.total).filter(
            region_id=OuterRef("name"),
            region_total__gt=100,
        )
        regions = Region.objects.filter(Exists(big_orders)).order_by("name")
        self.assertEqual([r.name for r in regions], [
            'earth',
            'mars',
            'proxima centauri',
            'sun',
        ])

    def test_fields_with_db_column(self):
        cte = CTE.recursive(
            lambda cte: WithDBColumn.objects.filter(id=10)
                .union(cte.join(WithDBColumn, id=cte.col.parent_id))
        )
        qs = with_cte(cte, select=cte)
        query = str(qs.query)
        self.assertIn("uid", query)
        self.assertIn("pid", query)
        self.assertEqual(
            [(i.id, i.parent_id) for i in qs],
            [(i, (i - 1) if i > 1 else None) for i in range(10, 0, -1)]
        )

    @pytest.mark.skipif(django.VERSION < (5, 2), reason='Requires Django 5.2+')
    def test_composite_primary_key(self):
        from .models import Site, WithCompositePK

        cte = CTE(WithCompositePK.objects.all())
        qs = with_cte(cte, select=cte).values(test=cte.col.pk)

        with pytest.raises(ValueError, match='reference column pairs'):
            str(qs.query)

        qs = with_cte(cte, select=cte).values(test1=cte.col.site, test2=cte.col.username)
        query = str(qs.query)
        self.assertIn("test1", query)
        self.assertIn("site_id", query)
        self.assertIn("test2", query)
        self.assertIn("username", query)
        self.assertEqual(list(qs), [
            {
                'test1': Site.objects.values_list("pk", flat=True).get(),
                'test2': "test_user",
            }
        ])

    def test_with_cte_does_not_modify_queryset(self):
        totals = CTE(
            Order.objects
            .values("region_id")
            .annotate(total=Sum("amount"))
        )
        orders = totals.join(Order, region=totals.col.region_id)
        query = str(orders.query)

        orders_with_cte = with_cte(totals, select=orders)

        self.assertEqual(str(orders.query), query)
        self.assertTrue(
            str(orders_with_cte.query).startswith('WITH RECURSIVE "cte"'))

    def test_with_cte_twice_on_same_queryset(self):
        totals = CTE(
            Order.objects
            .values("region_id")
            .annotate(total=Sum("amount"))
        )
        orders = totals.join(Order, region=totals.col.region_id)

        # Each call must add the CTE to its own copy of the queryset,
        # otherwise the WITH clause would contain the same CTE twice.
        first = with_cte(totals, select=orders)
        second = with_cte(totals, select=orders)

        self.assertEqual(len(first), 22)
        self.assertEqual(len(second), 22)
