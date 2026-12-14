from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from diversity_research.pubmed_byline_pilot import _read_records, apply_record


class PubMedBylinePilotTests(unittest.TestCase):
    def test_reads_structured_names_without_dropping_collective_slots(self):
        xml = """<PubmedArticleSet><PubmedArticle><MedlineCitation><PMID>123</PMID><Article>
        <ELocationID EIdType="doi" ValidYN="N">10.5555/invalid</ELocationID>
        <AuthorList CompleteYN="Y"><Author><LastName>García del Río</LastName><ForeName>María</ForeName>
        <Initials>M</Initials><Identifier Source="ORCID">0000-0002-1825-0097</Identifier></Author>
        <Author><CollectiveName>Example Group</CollectiveName></Author></AuthorList>
        </Article></MedlineCitation><PubmedData><ArticleIdList><ArticleId IdType="doi">10.5555/Example</ArticleId>
        </ArticleIdList></PubmedData></PubmedArticle></PubmedArticleSet>"""
        with TemporaryDirectory() as directory:
            path = Path(directory) / "records.xml"
            path.write_text(xml, encoding="utf-8")
            record, = _read_records(path)
        self.assertEqual(record["dois"], ["10.5555/example"])
        self.assertEqual(len(record["authors"]), 2)
        original = [{"given": "M.", "family": "García del Río", "affiliation": "Example University"}, {}]
        revised, reasons, evidence = apply_record(original, [0, 1], record)
        self.assertEqual(revised[0], {**original[0], "given": "María"})
        self.assertEqual(revised[1], original[1])
        self.assertEqual(reasons, {0: "newly_usable", 1: "non_person_or_invalid_pubmed_author"})
        self.assertEqual(evidence[0]["author_index"], 0)

    def test_unpunctuated_pubmed_initials_do_not_fill_a_given_name(self):
        original = [{"given": "E.", "family": "Chen"}]
        record = {"complete_list": True, "authors": [
            {"given": "ER", "family": "Chen", "initials": "ER", "orcid": None, "person": True}]}
        revised, reasons, evidence = apply_record(original, [0], record)
        self.assertEqual(revised, original)
        self.assertEqual(reasons, {0: "no_usable_name_part"})
        self.assertEqual(evidence, [])

    def test_multiple_compatible_authors_are_unresolved(self):
        original = [{"given": "J.", "family": "Smith"}, {"given": "John", "family": "Smith"}]
        record = {"complete_list": True, "authors": [
            {"given": "Julia", "family": "Smith", "initials": "J", "orcid": None, "person": True},
            {"given": "John", "family": "Smith", "initials": "J", "orcid": None, "person": True}]}
        revised, reasons, evidence = apply_record(original, [0], record)
        self.assertEqual(revised, original)
        self.assertEqual(reasons, {0: "ambiguous_or_incompatible_author"})
        self.assertEqual(evidence, [])

    def test_missing_family_requires_identical_orcid(self):
        identifier = "0000-0002-1825-0097"
        original = [{"given": "María"}]
        record = {"complete_list": True, "authors": [
            {"given": "María", "family": "García del Río", "initials": "M", "orcid": identifier, "person": True}]}
        _, reasons, _ = apply_record(original, [0], record)
        self.assertEqual(reasons, {0: "ambiguous_or_incompatible_author"})
        original[0]["orcid"] = identifier
        revised, reasons, _ = apply_record(original, [0], record)
        self.assertEqual(reasons, {0: "newly_usable"})
        self.assertEqual(revised, [{**original[0], "family": "García del Río"}])

    def test_refuses_truncated_pubmed_byline(self):
        original = [{"given": "J.", "family": "Smith"}]
        record = {"complete_list": False, "authors": [
            {"given": "Julia", "family": "Smith", "initials": "J", "orcid": None, "person": True}]}
        revised, reasons, _ = apply_record(original, [0], record)
        self.assertEqual(revised, original)
        self.assertEqual(reasons, {0: "byline_length_mismatch_or_incomplete"})
