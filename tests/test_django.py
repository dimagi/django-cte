from unittest import SkipTest

import django
from django.db import OperationalError, ProgrammingError
from django.db.models import Window
from django.db.models.functions import Rank, RowNumber
from django.test import TestCase

from django_cte import CTE, with_cte

from .models import Order, Region


class WindowFunctions(TestCase):

    def test_heterogeneous_filter_in_cte(self):
        if django.VERSION < (4, 2):
            raise SkipTest("feature added in Django 4.2")
        cte = CTE(
            Order.objects.annotate(
                region_amount_rank=Window(
                    Rank(), partition_by="region_id", order_by="-amount"
                ),
            )
            .order_by("region_id")
            .values("region_id", "region_amount_rank")
            .filter(region_amount_rank=1, region_id__in=["sun", "moon"])
        )
        qs = with_cte(cte, select=cte.join(Region, name=cte.col.region_id))
        print(qs.query)
        # ProgrammingError: column cte.region_id does not exist
        # WITH RECURSIVE "cte" AS (SELECT * FROM (
        #   SELECT "orders"."region_id" AS "col1", ...
        # "region" INNER JOIN "cte" ON "region"."name" = ("cte"."region_id")
        try:
            self.assertEqual({r.name for r in qs}, {"moon", "sun"})
        except (OperationalError, ProgrammingError) as err:
            if "cte.region_id" in str(err):
                raise SkipTest(
                    "window function auto-aliasing breaks CTE "
                    "column references"
                )
            raise
        if django.VERSION < (5, 2):
            assert 0, "unexpected pass"

    def test_filtered_window_on_cte(self):
        cte = CTE(
            Region.objects.filter(parent_id="sun").annotate(
                rn=Window(RowNumber(), order_by="name"),
            )
        )
        ranked = with_cte(cte, select=cte.queryset()).annotate(
            rank=Window(RowNumber(), order_by="rn")
        ).order_by("rank")
        for qs, names, expected_params in (
            (ranked, ["earth", "mars", "mercury", "venus"], ("sun",)),
            (ranked.filter(rank=2), ["mars"], ("sun", 2)),
        ):
            with self.subTest(names=names):
                self.assertEqual([region.name for region in qs], names)
                sql, params = qs.query.sql_with_params()
                self.assertEqual(params, expected_params)
                self.assertEqual(sql.count("WITH RECURSIVE"), 1)

    def test_filtered_window_keeps_nested_cte(self):
        moons = CTE(Region.objects.filter(parent_id="mars"), name="moons")
        planets = CTE(Region.objects.filter(parent_id="sun"), name="planets")
        qs = with_cte(planets, select=planets.queryset()).filter(
            name__in=with_cte(moons, select=moons.queryset()).values("parent_id")
        ).annotate(rank=Window(RowNumber(), order_by="name")).filter(rank=1)
        self.assertEqual([region.name for region in qs], ["mars"])
        sql, params = qs.query.sql_with_params()
        self.assertEqual(params, ("sun", "mars", 1))
        self.assertEqual(sql.count("WITH RECURSIVE"), 2)
