from django.db.models import Q
from django.test import TestCase

from .models import Bird, Location, City
from mcp_server import ModelQueryToolset, query_tool


class JSONQueryTest(TestCase):

    def setUp(self):
        cities = City.objects.bulk_create([
            City(name='New York', country='USA'),
            City(name='Paris', country='FRA')
        ])
        locs = Location.objects.bulk_create([
            Location(name='Park', description='A large park', city=cities[0]),
            Location(name='Forest', description='A dense forest', city=cities[1]),
            Location(name='Beach', description='A sunny beach', city=cities[0]),
        ])
        Bird.objects.bulk_create([
            Bird(location=locs[0], species='Sparrow', count=5),
            Bird(location=locs[0], species='Robin', count=3),
            Bird(location=locs[1], species='Eagle', count=2),
            Bird(location=locs[1], species='Hawk', count=4),
            Bird(location=locs[2], species='Seagull', count=10),
            Bird(location=locs[2], species='Pelican', count=7),
            Bird(location=locs[0], species='Pigeon', count=8),
            Bird(location=locs[1], species='Falcon', count=6),
            Bird(location=locs[2], species='Dove', count=1),
        ])

    def test_gen_schema(self):
        self.assertEqual(query_tool.generate_json_schema(Bird),
                         {
                             'description': 'Inventory of observation of a certain species of birds',
                             '$jsonSchema': {
                                 'bsonType': 'object',
                                 'properties': {
                                    'id': {
                                        'description': 'Primary unique identifier for this model',
                                        'bsonType': 'int'
                                    },
                                    'location': {
                                        'bsonType': 'objectId',
                                        'description': 'Reference to Location: The location of the observation',
                                        'ref': 'Location'
                                    },
                                    'species': {'bsonType': 'string'},
                                    'count': {'bsonType': 'int'}
                                 },
                                'required': ['species', 'count']}
                            }
                         )

    def _assert_bird_jsonquery_match(self, expectedqs, pipeline, count=None, **kwargs):
        birds = query_tool.apply_json_mango_query(Bird.objects.all().order_by("id"), pipeline, **kwargs)
        birds = list(birds)
        self.assertListEqual(list(expectedqs.values().order_by("id")), birds)
        if count is not None:
            self.assertEqual(count, len(birds))

    def test_query(self):
        # Test the query method
        birds = query_tool.apply_json_mango_query(Bird.objects.all(), [])
        birds = list(birds)
        self.assertEqual(Bird.objects.all().count(), len(birds))

        self._assert_bird_jsonquery_match(Bird.objects.filter(species__regex=".*r.*"),
        [
                {
                    "$match": {
                        "species": { "$regex": ".*r.*" }
                    }
                }
            ])

        self._assert_bird_jsonquery_match(Bird.objects.filter(species__regex=".*r.*"),
                                       [
                                              {
                                                  "$match": {
                                                      "species": {"$regex": ".*r.*"}
                                                  }
                                              }
                                          ])

        self._assert_bird_jsonquery_match(Bird.objects.filter(species__regex=".*r.*", count__gte=5),
                                          [
                                              {
                                                  "$match": {
                                                      "species": {"$regex": ".*r.*"},
                                                      "count": {"$gte": 5}
                                                  }
                                              }
                                          ], 1)

        self._assert_bird_jsonquery_match(Bird.objects.filter(Q(species__regex=".*r.*", count__gte=5)|Q(count__lt=3)),
                                          [
                                              {
                                                  "$match": {
                                                      "$or": [
                                                          { "species": {"$regex": ".*r.*"} },
                                                          { "count": {"$lt": 3} }
                                                    ]
                                                  }
                                              }
                                          ], 3)

    def test_query_with_lookup(self):
        self._assert_bird_jsonquery_match(
            Bird.objects.filter(Q(location__name="Forest") | Q(count__lt=3)),
            [
                {
                    "$lookup": {
                        "from": "location",
                        "localField": "location",
                        "foreignField": "_id",
                        "as": "loc"
                    }
                },
                {
                    "$match": {
                        "$or": [
                            {"count": {"$lt": 3}},
                            {"loc.name": "Forest"}
                        ]
                    }
                }
            ], 4)

        self._assert_bird_jsonquery_match(
            Bird.objects.filter(Q(location__city__country="USA")),
            [
                {
                    "$lookup": {
                        "from": "location",
                        "localField": "location",
                        "foreignField": "_id",
                        "as": "loc"
                    }
                },{
                    "$lookup": {
                        "from": "city",
                        "localField": "loc.city",
                        "foreignField": "_id",
                        "as": "city"
                    }
                },
                {
                    "$match": {"city.country": "USA"}
                }
            ], 6)

    def test_projection(self):
        res = query_tool.apply_json_mango_query(
            Bird.objects.all(),[
                {
                    "$lookup": {
                        "from": "location",
                        "localField": "location",
                        "foreignField": "_id",
                        "as": "loc"
                    }
                },{
                    "$lookup": {
                        "from": "city",
                        "localField": "loc.city",
                        "foreignField": "_id",
                        "as": "city"
                    }
                },
                {
                    "$match": {
                        "species": "Eagle"
                    }
                },
                {
                    "$project": {
                        "_id": 0,
                        "species": 1,
                        "country": "$city.country",
                    }
                }
            ]
        )

        res = list(res)
        self.assertEqual(len(res), 1)
        self.assertEqual(res[0]['species'], "Eagle")
        self.assertEqual(res[0]['country'], "FRA")


    def test_fulltext_search_stage(self):
        self._assert_bird_jsonquery_match(
            Bird.objects.filter(species__in=['Falcon','Eagle']), [
                {
                    "$search": {
                        "text": {
                            "query": "For l"
                        }
                    }
                }
            ],
            text_search_fields=['species','location__name']
        )

    def test_fulltext_search_match_text_op(self):
        res = self._assert_bird_jsonquery_match(
            Bird.objects.filter(species__in=['Falcon','Eagle']), [
                {
                    "$match": {
                        "$text": {
                            "$search": "l fore"
                        }
                    }
                }
            ],
            text_search_fields=['species','location__name']
        )

    def test_group_aggregations(self):
        pipeline = [
            {
                "$lookup": {
                    "from": "location",
                    "localField": "location",
                    "foreignField": "_id",
                    "as": "loc"
                }
            },
            {
                "$lookup": {
                    "from": "city",
                    "localField": "loc.city",
                    "foreignField": "_id",
                    "as": "city"
                }
            },{
                "$group": {
                    "_id": "$city.country",
                    "total": {"$sum": "$count"},
                    "average": {"$avg": "$count"},
                    "max_count": {"$max": "$count"},
                    "min_count": {"$min": "$count"},
                    "count": {"$count": 1}
                }
            }
        ]
        result = query_tool.apply_json_mango_query(Bird.objects.all(), pipeline)
        result = list(result)
        self.assertEqual(len(result), 2)  # Expect 2 distinct countries
        for row in result:
            self.assertTrue("city" in row and "country" in row["city"])
            self.assertEqual(set(row.keys()), {"total", "average", "count", "max_count", "min_count", "city"})
            if row["city"]["country"] == "USA":
                self.assertEqual(34, row["total"])
                self.assertEqual(10, row["max_count"])
                self.assertEqual(1, row["min_count"])
                self.assertEqual(6, row["count"] )
                self.assertEqual(5.666666666666667, row["average"])


    def test_group_aggregations(self):
        pipeline = [
            {
                "$lookup": {
                    "from": "location",
                    "localField": "location",
                    "foreignField": "_id",
                    "as": "loc"
                }
            },
            {
                "$lookup": {
                    "from": "city",
                    "localField": "loc.city",
                    "foreignField": "_id",
                    "as": "city"
                }
            },{
                "$group": {
                    "_id": None,
                    "total": {"$sum": "$count"},
                    "average": {"$avg": "$count"},
                    "max_count": {"$max": "$count"},
                    "min_count": {"$min": "$count"},
                    "count": {"$count": 1}
                }
            }
        ]
        result = query_tool.apply_json_mango_query(Bird.objects.all(), pipeline)
        result = list(result)
        self.assertEqual(len(result), 1)  # Expect 2 distinct countries
        row = result[0]
        self.assertEqual(set(row.keys()), {"total", "average", "count", "max_count", "min_count"})
        self.assertEqual(46, row["total"])
        self.assertEqual(10, row["max_count"])
        self.assertEqual(1, row["min_count"])
        self.assertEqual(9, row["count"] )
        self.assertEqual(5.111111111111111, row["average"])
        
        
    def test_group_multi_aggregations(self):
        # Add a location in france ot have more interesting stats
        loc=Location.objects.create(
            name="Place Broglie",
            city= City.objects.create(name='Strasbourg', country='FRA')
        )

        Bird.objects.bulk_create([
            Bird(location=loc, species='Sparrow', count=3),
            Bird(location=loc, species='Sparrow', count=5),
        ])
        pipeline = [
            {
                "$lookup": {
                    "from": "location",
                    "localField": "location",
                    "foreignField": "_id",
                    "as": "loc"
                }
            },
            {
                "$lookup": {
                    "from": "city",
                    "localField": "loc.city",
                    "foreignField": "_id",
                    "as": "city"
                }
            },{
                "$group": {
                    "_id": {
                        "country": "$city.country",
                        "species": "$species"
                    },
                    "total": {"$sum": "$count"},
                    "average": {"$avg": "$count"},
                    "max_count": {"$max": "$count"},
                    "min_count": {"$min": "$count"},
                    "count": {"$count": 1}
                }
            }
        ]
        result = query_tool.apply_json_mango_query(Bird.objects.all(), pipeline)
        result = list(result)
        print(result)
        self.assertEqual(len(result), len(set(Bird.objects.values_list("location__city__country","species"))))  # Expect 2 distinct countries/species combinations

        row = next(res for res in result if res["_id"]["country"] == "FRA" and res["_id"]["species"]=="Sparrow")

        self.assertEqual(set(row.keys()), {"_id", "total", "average", "count", "max_count", "min_count"})
        self.assertEqual(8, row["total"])
        self.assertEqual(5, row["max_count"])
        self.assertEqual(3, row["min_count"])
        self.assertEqual(2, row["count"] )
        self.assertEqual(4, row["average"])

class BirdPublicQuery(ModelQueryToolset):
    """A collection that publishes only part of its model, used by FieldPolicyTest."""
    model = Bird
    fields = ["id", "species"]
    collection_name = "birdpublic"


class FieldPolicyTest(TestCase):
    """
    `fields` and `exclude_fields` must be enforced, not merely advertised.

    Without a policy the pipeline ends in a bare `values()`, which projects every
    concrete field of the model, and `$project`/`$match`/`$sort`/`$group` accept any
    field name the client cares to send.
    """

    def setUp(self):
        self.city = City.objects.create(name='Paris', country='FRA')
        self.park = Location.objects.create(name='Park', description='Reserved for staff', city=self.city)
        self.forest = Location.objects.create(name='Forest', description='Off limits', city=self.city)
        Bird.objects.bulk_create([
            Bird(location=self.park, species='Sparrow', count=5),
            Bird(location=self.park, species='Robin', count=3),
            Bird(location=self.forest, species='Eagle', count=2),
        ])

    def _query(self, pipeline, field_policy=None, queryset=None):
        queryset = Bird.objects.all().order_by("id") if queryset is None else queryset
        return list(query_tool.apply_json_mango_query(queryset, pipeline, field_policy=field_policy))

    # -- what a policy is -------------------------------------------------

    def test_collection_declaring_nothing_has_no_policy(self):
        """A collection that declared nothing keeps publishing the whole model."""
        self.assertIsNone(query_tool.FieldPolicy.for_model(Bird))

        rows = self._query([])

        self.assertEqual({'id', 'location_id', 'species', 'count'}, set(rows[0]))

    def test_declared_fields_are_the_only_ones_returned(self):
        policy = query_tool.FieldPolicy.for_model(Bird, fields=["id", "species"])

        rows = self._query([], policy)

        self.assertEqual(3, len(rows))
        for row in rows:
            self.assertEqual({'id', 'species'}, set(row))

    def test_excluded_field_is_not_returned(self):
        policy = query_tool.FieldPolicy.for_model(Bird, exclude=["count"])

        rows = self._query([], policy)

        self.assertEqual({'id', 'location_id', 'species'}, set(rows[0]))

    def test_relation_is_projected_as_its_column(self):
        """A declared foreign key keeps the `<relation>_id` spelling a bare values() returns."""
        policy = query_tool.FieldPolicy.for_model(Bird, fields=["id", "location"])

        rows = self._query([], policy)

        self.assertEqual({'id', 'location_id'}, set(rows[0]))

    def test_declared_reverse_relation_does_not_multiply_rows(self):
        """A reverse relation is referenceable but must stay out of the projection."""
        policy = query_tool.FieldPolicy.for_model(Location, fields=["id", "name", "birds"])

        rows = self._query([], policy, queryset=Location.objects.all().order_by("id"))

        self.assertEqual(2, len(rows))
        self.assertEqual({'id', 'name'}, set(rows[0]))

    # -- the stages that name fields --------------------------------------

    def test_undeclared_field_cannot_be_projected(self):
        policy = query_tool.FieldPolicy.for_model(Bird, fields=["id", "species"])

        with self.assertRaises(ValueError) as ctx:
            self._query([{"$project": {"count": 1}}], policy)

        self.assertIn("count", str(ctx.exception))

    def test_declared_field_can_be_projected(self):
        policy = query_tool.FieldPolicy.for_model(Bird, fields=["id", "species"])

        rows = self._query([{"$project": {"species": 1}}], policy)

        self.assertEqual([{'species': 'Sparrow'}, {'species': 'Robin'}, {'species': 'Eagle'}], rows)

    def test_undeclared_field_cannot_be_matched(self):
        """Filtering on a hidden field would let a client read it by probing."""
        policy = query_tool.FieldPolicy.for_model(Bird, fields=["id", "species"])

        with self.assertRaises(ValueError):
            self._query([{"$match": {"count": {"$gt": 3}}}], policy)

    def test_undeclared_field_cannot_be_matched_through_a_boolean_stage(self):
        policy = query_tool.FieldPolicy.for_model(Bird, fields=["id", "species"])

        with self.assertRaises(ValueError):
            self._query([{"$match": {"$or": [{"species": "Robin"}, {"count": 2}]}}], policy)

    def test_declared_field_can_be_matched_and_result_stays_restricted(self):
        policy = query_tool.FieldPolicy.for_model(Bird, fields=["id", "species"])

        rows = self._query([{"$match": {"species": "Robin"}}], policy)

        self.assertEqual(1, len(rows))
        self.assertEqual({'id', 'species'}, set(rows[0]))

    def test_undeclared_field_cannot_be_sorted_on(self):
        policy = query_tool.FieldPolicy.for_model(Bird, fields=["id", "species"])

        with self.assertRaises(ValueError):
            self._query([{"$sort": {"count": -1}}], policy)

    def test_declared_field_can_be_sorted_on(self):
        policy = query_tool.FieldPolicy.for_model(Bird, fields=["id", "species"])

        rows = self._query([{"$sort": {"species": 1}}], policy)

        self.assertEqual(['Eagle', 'Robin', 'Sparrow'], [row['species'] for row in rows])

    def test_undeclared_field_cannot_be_grouped_on(self):
        policy = query_tool.FieldPolicy.for_model(Bird, fields=["id", "species"])

        with self.assertRaises(ValueError):
            self._query([{"$group": {"_id": "$count", "total": {"$sum": 1}}}], policy)

    def test_undeclared_field_cannot_be_aggregated(self):
        policy = query_tool.FieldPolicy.for_model(Bird, fields=["id", "species"])

        with self.assertRaises(ValueError):
            self._query([{"$group": {"_id": "$species", "total": {"$sum": "$count"}}}], policy)

    def test_aggregation_over_declared_fields_still_works(self):
        """The policy must not get in the way of $group, whose annotations are expressions."""
        policy = query_tool.FieldPolicy.for_model(Bird, fields=["id", "species", "count"])

        rows = self._query([{"$group": {"_id": "$species", "total": {"$sum": "$count"}}}], policy)

        self.assertEqual({('Eagle', 2), ('Robin', 3), ('Sparrow', 5)},
                         {(row['species'], row['total']) for row in rows})

    def test_raw_relation_traversal_is_rejected(self):
        """`__` paths are not part of the DSL and would walk straight past the policy."""
        policy = query_tool.FieldPolicy.for_model(Bird, fields=["id", "species", "location"])

        with self.assertRaises(ValueError):
            self._query([{"$match": {"location__description": "Off limits"}}], policy)

    # -- $lookup must not be a way around the joined collection's policy ---

    def _bird_policy_with_related(self, location_policy):
        return query_tool.FieldPolicy.for_model(
            Bird, fields=["id", "species", "location"],
            related_resolver=lambda model: location_policy if model is Location else None)

    def _lookup_pipeline(self, projected):
        return [
            {"$lookup": {"from": "location", "localField": "location", "foreignField": "id", "as": "loc"}},
            {"$project": {"species": 1, "place": f"$loc.{projected}"}},
        ]

    def test_lookup_cannot_reach_a_field_the_joined_collection_hides(self):
        location_policy = query_tool.FieldPolicy.for_model(Location, fields=["id", "name"])
        policy = self._bird_policy_with_related(location_policy)

        with self.assertRaises(ValueError) as ctx:
            self._query(self._lookup_pipeline("description"), policy)

        self.assertIn("description", str(ctx.exception))

    def test_lookup_can_reach_a_field_the_joined_collection_declares(self):
        location_policy = query_tool.FieldPolicy.for_model(Location, fields=["id", "name"])
        policy = self._bird_policy_with_related(location_policy)

        rows = self._query(self._lookup_pipeline("name"), policy)

        self.assertEqual({('Sparrow', 'Park'), ('Robin', 'Park'), ('Eagle', 'Forest')},
                         {(row['species'], row['place']) for row in rows})

    def test_lookup_on_an_undeclared_relation_is_rejected(self):
        policy = query_tool.FieldPolicy.for_model(Bird, fields=["id", "species"])

        with self.assertRaises(ValueError):
            self._query(self._lookup_pipeline("name"), policy)

    # -- the executor is what wires the policy in -------------------------

    def test_query_executor_applies_the_collection_policy(self):
        executor = query_tool._QueryExecutor({"birdpublic": BirdPublicQuery}, context=None, request=None)

        ret = executor.query("birdpublic", [])

        self.assertEqual(1, len(ret))
        self.assertIn("Sparrow", ret[0].text)
        self.assertNotIn("count", ret[0].text)

    def test_query_executor_rejects_a_hidden_field(self):
        executor = query_tool._QueryExecutor({"birdpublic": BirdPublicQuery}, context=None, request=None)

        with self.assertRaises(ValueError):
            executor.query("birdpublic", [{"$project": {"count": 1}}])


class TextSearchFieldPolicyTest(TestCase):
    """Full text search must not reach a field the collection hides."""

    def test_excluded_field_is_not_searchable(self):
        class _ExcludingQuery(ModelQueryToolset):
            model = Location
            exclude_fields = ["description"]
            collection_name = "locationnodesc"

        self.assertEqual({"name"}, _ExcludingQuery.get_text_search_fields())

    def test_search_fields_cannot_reintroduce_an_excluded_field(self):
        class _ContradictoryQuery(ModelQueryToolset):
            model = Location
            exclude_fields = ["description"]
            search_fields = ["name", "description"]
            collection_name = "locationcontradictory"

        self.assertEqual({"name"}, _ContradictoryQuery.get_text_search_fields())

    def test_collection_declaring_nothing_searches_every_text_field(self):
        class _OpenQuery(ModelQueryToolset):
            model = Location
            collection_name = "locationopen"

        self.assertEqual({"name", "description"}, _OpenQuery.get_text_search_fields())


class FieldPolicyInheritanceTest(TestCase):
    """A subclass must get its own policy, not the one cached on the class it refines."""

    def test_subclass_narrowing_fields_is_not_served_the_parent_policy(self):
        class _WideQuery(ModelQueryToolset):
            model = Bird
            fields = ["id", "species", "count"]
            collection_name = "birdwide"

        class _NarrowQuery(_WideQuery):
            fields = ["id"]
            collection_name = "birdnarrow"

        self.assertEqual(('id', 'species', 'count'), _WideQuery.get_field_policy().projection)
        self.assertEqual(('id',), _NarrowQuery.get_field_policy().projection)
