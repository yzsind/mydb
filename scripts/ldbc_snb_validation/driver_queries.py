"""GQL translations for the MySQL protocol adapter used by the SNB driver."""

from collections import Counter


def grouped_batches(reader, keys, pattern, fields, size=512):
    """Bound the working set and split a read at an explicit resource limit."""
    from itertools import batched
    from mysql.connector import Error

    def read(group):
        inputs = ",".join(map(str, group))
        try:
            return reader.get(f"FOR k IN [{inputs}] MATCH " + pattern, fields)
        except Error as exc:
            exhausted = any(message in str(exc) for message in (
                "GQL adjacency examination limit exceeded", "query memory limit exceeded",
            ))
            if len(group) == 1 or not exhausted:
                raise
            middle = len(group) // 2
            return read(group[:middle]) + read(group[middle:])

    for group in batched(sorted(keys), size):
        yield from read(group)


def forums_with_posts(reader, person_id, min_date, limit):
    friends = nearby_people(reader, person_id)
    # Count matched posts inside the database, retaining memberships without posts.
    # A forum can appear in several disjoint person batches.
    rows = grouped_batches(
        reader, friends,
        f"(p:Person {{id:k}})<-[e:HAS_MEMBER WHERE e.joinDate > {int(min_date)}]-(f:Forum) "
        "OPTIONAL MATCH (p)<-[:HAS_CREATOR]-(post:Post)<-[:CONTAINER_OF]-(f)",
        "f.id COUNT(post)",
    )
    counts = Counter()
    for forum_id, count in rows:
        counts[forum_id] += count
    ranked = sorted(counts, key=lambda key: (-counts[key], key))
    top = ranked[:limit]
    titles = dict(reader.by_ids(top, "(f:Forum {id:k})", "f.id f.title"))
    return [(titles[key], counts[key]) for key in top]


def messages_by_country(reader, parameters):
    from reads import DAY, PERSON, focus, literal

    friends = nearby_people(reader, parameters["personIdQ3"])
    start = parameters["startDate"]
    end = start + parameters["durationDays"] * DAY
    x, y = parameters["countryXName"], parameters["countryYName"]
    counts = {}
    for country in dict.fromkeys((x, y)):
        root = focus("Place & Country", country, "c", "name")
        rows = reader.get(
            f"MATCH {root}<-[:IS_LOCATED_IN]-(m:Message WHERE "
            f"m.creationDate >= {start} AND m.creationDate < {end})-[:HAS_CREATOR]->(p:Person)",
            "p.id COUNT(m)",
        )
        counts[country] = {person: count for person, count in rows if person in friends}
    both = counts[x].keys() & counts[y].keys()
    people = reader.by_ids(
        both,
        "(p:Person {id:k})-[:IS_LOCATED_IN]->(:City)-[:IS_PART_OF]->"
        f"(home:Country WHERE home.name <> {literal(x)} AND home.name <> {literal(y)})",
        PERSON,
    )
    results = [
        (person, first, last, counts[x][person], counts[y][person], sum(c[person] for c in counts.values()))
        for person, first, last in people
    ]
    return sorted(results, key=lambda row: (-row[-1], row[0]))[: parameters.get("limit", 20)]


def employees_by_country(reader, parameters):
    from reads import PERSON, focus

    friends = nearby_people(reader, parameters["personIdQ11"])
    root = focus("Place & Country", parameters["countryName"], "country", "name")
    rows = reader.get(
        f"MATCH {root}<-[:IS_LOCATED_IN]-(o:Company)"
        f"<-[e:WORK_AT WHERE e.workFrom < {int(parameters['workFromYear'])}]-(p:Person)",
        PERSON + " o.name e.workFrom",
    )
    eligible = [row for row in rows if row[0] in friends]
    eligible.sort(key=lambda row: row[3], reverse=True)
    eligible.sort(key=lambda row: (row[4], row[0]))
    return eligible[: parameters.get("limit", 20)]


def recent_messages(reader, parameters, direct=False):
    """Run the final ordered join once for the distinct one- and two-hop friends."""
    from reads import MESSAGE, PERSON

    friends = ([friend for _, friend in reader.person_neighbors([parameters["personIdQ2"]])]
               if direct else nearby_people(reader, parameters["personIdQ9"]))
    if not friends:
        return []
    ids = ",".join(map(str, sorted(friends)))
    cutoff = int(parameters["maxDate"])
    limit = int(parameters.get("limit", 20))
    rows = reader.get(
        f"FOR k IN [{ids}] MATCH (p:Person {{id:k}})<-[:HAS_CREATOR]-"
        f"(m:Message WHERE m.creationDate {'<=' if direct else '<'} {cutoff})",
        PERSON + " " + MESSAGE,
        f"ORDER BY m.creationDate DESC, m.id LIMIT {limit}",
    )
    return [(*row[:4], row[4] or row[5], row[6]) for row in rows]



def frontier_levels(reader, start, depth):
    """Expand distinct endpoint sets. Keep path multiplicity in ordinary MATCH queries."""
    seen = current = {start}
    from itertools import batched
    for _ in range(depth):
        reached = set()
        for batch in batched(sorted(current), 256):
            keys = ",".join(map(str, batch))
            rows = reader.get(f"FOR k IN [{keys}] MATCH (:Person {{id:k}})-[:KNOWS]-(p:Person)",
                              "p.id", distinct=True)
            reached.update(value for value, in rows)
        current = reached - seen
        seen = seen | current
        yield current


def recommended_friends(reader, parameters):
    from datetime import datetime, timezone

    _, candidates = reader.levels(parameters["personIdQ10"], 2)
    month = parameters["month"]
    people = {}
    for person, birthday in reader.by_ids(candidates, "(p:Person {id:k})", "p.id p.birthday"):
        born = datetime.fromtimestamp(birthday / 1000, timezone.utc)
        if (born.month == month and born.day >= 21) or (born.month == month % 12 + 1 and born.day < 22):
            people[person] = 0
    if not people:
        return []
    posts = "(p:Person {id:k})<-[:HAS_CREATOR]-(m:Post)"
    for person, count in reader.by_ids(people, posts, "p.id COUNT(m)"):
        people[person] -= count
    seed = int(parameters["personIdQ10"])
    tags = reader.get(f"MATCH (:Person {{id:{seed}}})-[:HAS_INTEREST]->(t:Tag)", "t.id", distinct=True)
    if tags:
        keys = ",".join(str(t) for t, in tags)
        for person, _ in reader.by_ids(people, posts + f"-[:HAS_TAG]->(t:Tag WHERE t.id IN [{keys}])",
                                       "p.id m.id", distinct=True):
            people[person] += 2
    top = sorted(people, key=lambda p: (-people[p], p))[:parameters["limit"]]
    profiles = {row[0]: row for row in reader.by_ids(top,
        "(p:Person {id:k})-[:IS_LOCATED_IN]->(c:City)", "p.id p.firstName p.lastName p.gender c.name")}
    return [(*profiles[p][:3], people[p], *profiles[p][3:]) for p in top]


def tag_experts(reader, parameters):
    from reads import focus
    base = parameters["tagClassName"]
    tags = dict(reader.get("MATCH " + focus("TagClass", base, "c", "name") +
        "<-[:IS_SUBCLASS_OF]-{0,15}(:TagClass)<-[:HAS_TYPE]-(t:Tag)", "t.id t.name", distinct=True))
    tags.update(reader.get("MATCH " + focus("Tag", base, "t", "name"), "t.id t.name"))
    if not tags:
        return []
    keys = ",".join(map(str, sorted(tags)))
    matches = reader.get("MATCH " + focus("Person", parameters["personIdQ12"]) +
        "-[:KNOWS]-(p:Person)<-[:HAS_CREATOR]-(m:Comment)-[:REPLY_OF]->(:Post)" +
        f"-[:HAS_TAG]->(t:Tag WHERE t.id IN [{keys}])", "p.id m.id t.id", distinct=True)
    from collections import defaultdict
    names, comments = defaultdict(set), defaultdict(set)
    for p, m, t in matches:
        names[p].add(tags[t])
        comments[p].add(m)
    top = sorted(names, key=lambda p: (-len(comments[p]), p))[:parameters["limit"]]
    profiles = {row[0]: row for row in reader.by_ids(top, "(p:Person {id:k})", "p.id p.firstName p.lastName")}
    return [(*profiles[p], sorted(names[p]), len(comments[p])) for p in top]


def weighted_paths(reader, parameters):
    from itertools import batched

    source = parameters["person1IdQ14StartNode"]
    target = parameters["person2IdQ14EndNode"]
    paths = reader.all_paths(source, target)
    pairs = {tuple(sorted((a, b))) for path in paths for a, b in zip(path, path[1:])}
    weights = Counter()
    for batch in batched(sorted(pairs), 8):
        records = ",".join(f"{{a:{a},b:{b}}},{{a:{b},b:{a}}}" for a, b in batch)
        reader.cur.execute(
            f"FOR r IN [{records}] MATCH (p:Person {{id:r.b}}) "
            "MATCH (s:Person {id:r.a})<-[:HAS_CREATOR]-(:Comment)-[:REPLY_OF]->(m:Message)-[:HAS_CREATOR]->(p) "
            "RETURN CAST(s.id AS INT64) AS sender, CAST(p.id AS INT64) AS receiver, "
            "m IS LABELED Post AS post, COUNT(*) AS n"
        )
        for a, b, post, count in reader.cur.fetchall():
            weights[tuple(sorted((a, b)))] += count * (1.0 if post else 0.5)
    return sorted([(list(path), sum(weights[tuple(sorted(pair))] for pair in zip(path, path[1:])))
                   for path in paths], key=lambda item: -item[1])


def friends_named(reader, params):
    """Probe rare names from both ends. Expand from the source for common names."""
    from collections import defaultdict
    from itertools import batched
    from reads import focus

    seed = int(params["personIdQ1"])
    limit = params["limit"]
    people = dict(reader.get("MATCH " + focus("Person", params["firstName"], "p", "firstName"),
                             "p.id p.lastName"))
    people.pop(seed, None)
    distance = {}
    if len(people) > max(32, 4 * limit):
        for hops, frontier in enumerate(reader.levels(seed, 3), 1):
            distance.update((person, hops) for person in people.keys() & frontier)
            if len(distance) >= limit:
                break
    else:
        for keys in batched(sorted(people), 32):
            ids = ",".join(map(str, keys))
            rows = reader.get(
                f"FOR k IN [{ids}] MATCH (a:Person {{id:{seed}}}), (b:Person {{id:k}}) "
                "MATCH path = ANY SHORTEST (a)-[:KNOWS]-{1,3}(b)", "b.id PATH_LENGTH(path)"
            )
            distance.update(rows)

    top = sorted(distance, key=lambda person: (distance[person], people[person], person))[:limit]
    profiles = {row[0]: row[1:] for row in reader.by_ids(
        top, "(p:Person {id:k})-[:IS_LOCATED_IN]->(c:City)",
        "p.id p.birthday p.creationDate p.gender p.browserUsed p.locationIP p.email p.language c.name",
    )}
    affiliations = []
    for relation, place, field in (("STUDY_AT", "City", "classYear"), ("WORK_AT", "Country", "workFrom")):
        values = defaultdict(list)
        for person, org, year, city in reader.by_ids(
            top, f"(p:Person {{id:k}})-[e:{relation}]->(o:Organisation)-[:IS_LOCATED_IN]->(c:{place})",
            f"p.id o.name e.{field} c.name",
        ):
            values[person].append(dict(organizationName=org, year=year, placeName=city))
        affiliations.append(values)
    result = []
    for person in top:
        born, created, gender, browser, ip, email, language, city = profiles[person]
        result.append((person, people[person], distance[person], born, created, gender, browser, ip,
                       email.split(";") if email else [], language.split(";") if language else [],
                       city, affiliations[0][person], affiliations[1][person]))
    return result


def new_topics(reader, parameters):
    from reads import DAY, focus

    start = int(parameters["startDate"])
    end = start + DAY * int(parameters["durationDays"])
    reader.cur.execute(
        "MATCH " + focus("Person", parameters["personIdQ4"]) +
        f"-[:KNOWS]-(:Person)<-[:HAS_CREATOR]-(m:Post WHERE m.creationDate < {end})-[:HAS_TAG]->(t:Tag) "
        f"RETURN CAST(t.name AS STRING) AS tag, m.creationDate < {start} AS earlier, COUNT(DISTINCT m) AS posts"
    )
    counts, prior = {}, set()
    for tag, earlier, posts in reader.cur.fetchall():
        if earlier:
            prior.add(tag)
        else:
            counts[tag] = posts
    ranked = sorted(counts.keys() - prior, key=lambda t: (-counts[t], t))
    return [(t, counts[t]) for t in ranked[:parameters["limit"]]]


def nearby_people(reader, person):
    """Union the first two endpoint sets in the graph engine."""
    if getattr(reader, "native_frontier", False):
        from reads import focus
        values = reader.get("MATCH " + focus("Person", person) + "-[:KNOWS]-{1,2}(p:Person)",
                            "p.id", distinct=True)
        return {p for p, in values if p != person}
    return set.union(*reader.levels(person, 2))


def install_profiled_reads(reader_type):
    from reads import focus

    reader_type.native_frontier = True
    prior_shortest = reader_type.shortest_length
    def shortest(reader, source, target):
        if source == target:
            return 0
        rows = reader.get(f"MATCH {focus('Person', source, 'a')}, {focus('Person', target, 'b')} "
                          "MATCH p = ANY SHORTEST (a)-[:KNOWS]-{0,16}(b)", "PATH_LENGTH(p)")
        return rows[0][0] if rows else prior_shortest(reader, source, target)
    reader_type.shortest_length = shortest
    reader_type.levels = frontier_levels


def run_bridge():
    """Start the Java driver's Python bridge with the grouped read implementation."""
    import argparse
    import runpy
    import sys
    from pathlib import Path

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--adapter-dir", required=True, type=Path, help="Directory containing bridge.py and reads.py")
    parser.add_argument("--port", type=int, default=14951)
    parser.add_argument("--grouped-only", action="store_true", help="Use the grouped forum query with the original country queries")
    parser.add_argument("--ordered-messages", action="store_true",
                        help="Use the ordered message query with an INT64 index on Message.creationDate")
    parser.add_argument("--set-joins", action="store_true",
                        help="Use set predicates, endpoint projection and bound shortest paths")
    args = parser.parse_args()
    adapter = args.adapter_dir.resolve()
    sys.path.insert(0, str(adapter))
    from reads import Reads

    if args.set_joins:
        install_profiled_reads(Reads)
    original = Reads.complex

    def complex_read(reader, number, parameters):
        if args.set_joins:
            if number == 1:
                return friends_named(reader, parameters)
            if number == 2:
                return recent_messages(reader, parameters, direct=True)
            if number == 4:
                return new_topics(reader, parameters)
            if number == 10:
                return recommended_friends(reader, parameters)
            if number == 14:
                return weighted_paths(reader, parameters)
            if number == 12:
                return tag_experts(reader, parameters)
        if number == 9 and args.ordered_messages:
            return recent_messages(reader, parameters)
        if number == 3 and not args.grouped_only:
            return messages_by_country(reader, parameters)
        if number == 11 and not args.grouped_only:
            return employees_by_country(reader, parameters)
        if number == 5:
            return forums_with_posts(reader, parameters["personIdQ5"], parameters["minDate"], parameters.get("limit", 20))
        return original(reader, number, parameters)

    Reads.complex = complex_read
    sys.argv = [str(adapter / "bridge.py"), "--port", str(args.port)]
    runpy.run_path(sys.argv[0], run_name="__main__")


if __name__ == "__main__":
    run_bridge()
