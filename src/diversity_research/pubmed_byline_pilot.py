"""Evaluate PubMed author names on the same DOIs as the OpenAlex work-name pilot."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
from tempfile import NamedTemporaryFile
import time
import xml.etree.ElementTree as ET

import requests

from .full_wgnd import _sha256
from .lib import _INITIALS, decode_authors, name_query, normalize_name
from .merge_openalex_authors import _doi_key, _given_compatible, _orcid_key, _text
from .openalex_byline_pilot import _latest, _sample, _write_json
from .target_dois import _author_needs_name, _paper_status


_EUTILS = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/"
_SEARCH_BATCH = 25
_FETCH_BATCH = 100


def _read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def _batch(values, size):
    for offset in range(0, len(values), size):
        yield values[offset:offset + size]


def _request(session, operation, params, path):
    if path.exists():
        return
    for attempt in range(3):
        time.sleep(0.4)
        try:
            response = session.get(_EUTILS + operation + ".fcgi", params=params, timeout=(10, 45))
        except (requests.ConnectionError, requests.Timeout):
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)
            continue
        if response.status_code == 200:
            with NamedTemporaryFile(dir=path.parent, delete_on_close=False) as stream:
                stream.write(response.content)
                stream.close()
                Path(stream.name).replace(path)
            return
        retry = response.headers.get("Retry-After", "")
        delay = int(retry) if retry.isdecimal() else 2 ** attempt
        if response.status_code not in (429, 500, 502, 503, 504) or attempt == 2 or delay > 60:
            raise RuntimeError(f"PubMed {operation} returned HTTP {response.status_code}.")
        time.sleep(delay)


def _search_ids(path):
    result = _read_json(path).get("esearchresult", {})
    ids = result.get("idlist", [])
    if "count" not in result or result.get("errorlist") or int(result["count"]) != len(ids):
        raise ValueError(f"PubMed search response {path.name} is incomplete or invalid.")
    if any(not identifier.isascii() or not identifier.isdecimal() for identifier in ids):
        raise ValueError(f"PubMed search response {path.name} has an invalid PMID.")
    return ids


def fetch(source, directory):
    sample, sample_sha = _sample(source)
    dois = sorted({_doi_key(row["doi"]) for row in sample})
    if len(dois) != len(sample) or any(not doi or '"' in doi or not doi.isprintable() for doi in dois):
        raise ValueError("The sample must have distinct, searchable DOI keys.")
    directory.mkdir(parents=True, mode=0o700, exist_ok=True)
    searches = list(_batch(dois, _SEARCH_BATCH))
    plan = {"sample_sha256": sample_sha, "doi_batches": searches}
    plan_path = directory / "request_plan.json"
    if plan_path.exists() and _read_json(plan_path) != plan:
        raise ValueError("This output directory belongs to a different PubMed request plan.")
    _write_json(plan_path, plan)
    started = datetime.now(timezone.utc).isoformat()
    pmids, responses = set(), {}
    with requests.Session() as session:
        session.params.update({"db": "pubmed", "tool": "diversity_research"})
        if email := os.environ.get("NCBI_EMAIL"):
            session.params["email"] = email
        for index, group in enumerate(searches):
            path = directory / f"esearch_{index:03}.json"
            term = " OR ".join(f'"{doi}"[AID]' for doi in group)
            _request(session, "esearch", {"term": term, "retmode": "json", "retmax": 250}, path)
            pmids.update(_search_ids(path))
            responses[path.name] = _sha256(path)
            if (index + 1) % 10 == 0:
                print(f"Searched {(index + 1) * _SEARCH_BATCH:,} sample DOIs.", flush=True)
        for index, group in enumerate(_batch(sorted(pmids), _FETCH_BATCH)):
            path = directory / f"efetch_{index:03}.xml"
            _request(session, "efetch", {"id": ",".join(group), "retmode": "xml"}, path)
            records = _read_records(path)
            if {record["pmid"] for record in records} != set(group):
                raise ValueError(f"PubMed fetch response {path.name} differs from the requested PMIDs.")
            responses[path.name] = _sha256(path)
    audit = {"provider": "NLM PubMed", "source": _EUTILS, "searched_dois": len(dois),
             "candidate_pmids": len(pmids), "sample_sha256": sample_sha, "responses": responses,
             "run_started_utc": started, "run_finished_utc": datetime.now(timezone.utc).isoformat()}
    _write_json(directory / "fetch_audit.json", audit)
    return {key: audit[key] for key in ("searched_dois", "candidate_pmids")}


def _read_author(node):
    orcids = {_orcid_key(identifier.text) for identifier in node.findall("Identifier")
              if identifier.get("Source", "").casefold() == "orcid"} - {None}
    return {"given": _text(node.findtext("ForeName")), "family": _text(node.findtext("LastName")),
            "initials": _text(node.findtext("Initials")), "orcid": next(iter(orcids)) if len(orcids) == 1 else None,
            "person": node.find("CollectiveName") is None and node.get("ValidYN") != "N" and len(orcids) <= 1}


def _read_records(path):
    root = ET.parse(path).getroot()
    if root.tag != "PubmedArticleSet" or root.find(".//ERROR") is not None:
        raise ValueError(f"PubMed fetch response {path.name} is invalid.")
    records = []
    for record in root:
        if record.tag == "PubmedArticle":
            pmid = record.findtext("./MedlineCitation/PMID")
            article = record.find("./MedlineCitation/Article")
            ids = record.findall("./PubmedData/ArticleIdList/ArticleId")
            if article is not None:
                ids.extend(x for x in article.findall("ELocationID") if x.get("EIdType") == "doi"
                           and x.get("ValidYN") != "N")
        elif record.tag == "PubmedBookArticle":
            pmid = record.findtext("./BookDocument/PMID")
            article = None
            ids = record.findall("./BookDocument/ArticleIdList/ArticleId")
            ids += record.findall("./PubmedBookData/ArticleIdList/ArticleId")
        else:
            raise ValueError(f"Unsupported record type in PubMed response {path.name}.")
        dois = sorted({_doi_key(identifier.text) for identifier in ids
                       if identifier.get("IdType", identifier.get("EIdType")) == "doi" and identifier.text})
        author_list = article.find("AuthorList") if article is not None else None
        authors = [_read_author(node) for node in author_list.findall("Author")] if author_list is not None else []
        records.append({"pmid": pmid, "dois": dois, "authors": authors,
                        "complete_list": author_list is not None and author_list.get("CompleteYN") != "N"})
    return records


def _compatible(author, candidate):
    if not isinstance(author, dict) or not candidate["person"] or not candidate["family"]:
        return False
    existing_orcid = _orcid_key(author.get("orcid"))
    supplied_orcid = candidate["orcid"]
    if existing_orcid and supplied_orcid and existing_orcid != supplied_orcid:
        return False
    family = _text(author.get("family"))
    if family:
        if normalize_name(family) != normalize_name(candidate["family"]):
            return False
    elif not existing_orcid or existing_orcid != supplied_orcid:
        return False
    given, other = _text(author.get("given")), candidate["given"]
    return not given or not other or _given_compatible(given, other) or _given_compatible(other, given)


def apply_record(original, gaps, record):
    if not record["complete_list"] or len(original) != len(record["authors"]):
        return original, {i: "byline_length_mismatch_or_incomplete" for i in gaps}, []
    pubmed = record["authors"]
    updated, outcomes, evidence = original.copy(), {}, []
    for i in gaps:
        author, candidate = original[i], pubmed[i]
        if not candidate["person"]:
            outcomes[i] = "non_person_or_invalid_pubmed_author"
            continue
        matches = [j for j, entry in enumerate(pubmed) if _compatible(author, entry)]
        reciprocal = [j for j, entry in enumerate(original) if _compatible(entry, candidate)]
        if matches != [i] or reciprocal != [i]:
            outcomes[i] = "ambiguous_or_incompatible_author"
            continue
        name = dict(author)
        given = candidate["given"]
        if (not name_query(author.get("given")).candidates and name_query(given).candidates
                and normalize_name(given) != normalize_name(candidate["initials"] or "")):
            name["given"] = given
        if not _text(author.get("family")) and not _INITIALS.fullmatch(normalize_name(candidate["family"])):
            name["family"] = candidate["family"]
        if name == author:
            outcomes[i] = "no_usable_name_part"
            continue
        updated[i] = name
        outcomes[i] = "partial_update" if _author_needs_name(name) else "newly_usable"
        evidence.append({"author_index": i, "pubmed_author": candidate, "previous": author, "updated": name})
    return updated, outcomes, evidence


def _load_inputs(source, directory):
    sample, sample_sha = _sample(source)
    openalex_audit = _read_json(source / "results.json")
    openalex_changes = source / "changes.json"
    changes_sha = _sha256(openalex_changes)
    if (openalex_audit["sample_sha256"] != sample_sha or openalex_audit["changes_sha256"] != changes_sha):
        raise ValueError("The OpenAlex pilot changes differ from the recorded input or output checksum.")
    changes = _read_json(openalex_changes)
    lookup = {row["doi"]: row for row in changes}
    if len(lookup) != len(changes) or not lookup.keys() <= {row["doi"] for row in sample}:
        raise ValueError("The OpenAlex changes contain duplicate or non-sample DOIs.")
    for row in sample:
        _latest(row, [lookup])
    audit = _read_json(directory / "fetch_audit.json")
    if audit["sample_sha256"] != sample_sha:
        raise ValueError("The PubMed download differs from the current sample.")
    records = defaultdict(list)
    for file, digest in sorted(audit["responses"].items()):
        path = directory / file
        if _sha256(path) != digest:
            raise ValueError(f"Cached response {file} differs from its recorded checksum.")
        if path.suffix == ".xml":
            for record in _read_records(path):
                for doi in record["dois"]:
                    records[doi].append(record)
    return sample, records, audit, changes_sha


def evaluate(source, directory):
    rows, records, audit, baseline_sha = _load_inputs(source, directory)
    fields, eras, reasons = defaultdict(Counter), defaultdict(Counter), Counter()
    counts, changes = Counter(), []
    for row in rows:
        doi = row["doi"]
        _, authors = decode_authors(row["authors"])
        gaps = [i for i, author in enumerate(authors) if _author_needs_name(author)]
        matches = records.get(_doi_key(doi), [])
        usable_record = len(matches) == 1 and len(matches[0]["dois"]) == 1
        if usable_record:
            updated, outcomes, evidence = apply_record(authors, gaps, matches[0])
        else:
            updated, evidence = authors, []
            outcome = "pubmed_doi_ambiguous" if matches else "pubmed_doi_unmatched"
            outcomes = dict.fromkeys(gaps, outcome)
        payload = json.dumps(updated, ensure_ascii=False)
        complete = bool(evidence) and _paper_status(payload) == "complete"
        statistics = {"sample_dois": 1, "pubmed_dois_matched": bool(matches),
                      "incomplete_dois_before_pubmed": bool(gaps),
                      "pubmed_matched_incomplete_dois": bool(matches) and bool(gaps),
                      "paper_has_unique_pubmed_record": usable_record,
                      "positions_targeted": len(gaps), "positions_on_pubmed_matched_dois": len(gaps) if matches else 0,
                      "papers_updated": bool(evidence), "papers_newly_complete": complete,
                      "positions_updated": len(evidence),
                      "positions_newly_usable": sum(result == "newly_usable" for result in outcomes.values())}
        counts.update(statistics)
        fields[str(row["field_id"])].update(statistics)
        era = "unknown" if not row["year"] else "2002_onward" if row["year"] >= 2002 else "before_2002"
        eras[era].update(statistics)
        reasons.update(outcomes.values())
        if evidence:
            changes.append({"doi": doi, "pmid": matches[0]["pmid"], "authors": payload,
                            "authors_original": row["authors"], "evidence": evidence, "complete_byline": complete})
    if sum(reasons.values()) != counts["positions_targeted"] or len(changes) != counts["papers_updated"]:
        raise ValueError("The PubMed results do not reconcile with the sample.")
    _write_json(directory / "changes.json", changes)
    results = {"fetch": audit, "openalex_changes_sha256": baseline_sha, "counts": dict(counts),
               "positions_by_outcome": dict(reasons), "by_field": dict(fields), "by_publication_period": dict(eras),
               "changes_sha256": _sha256(directory / "changes.json"), "python_version": sys.version.split()[0],
               "requests_version": requests.__version__}
    _write_json(directory / "results.json", results)
    return {"counts": dict(counts), "positions_by_outcome": dict(reasons)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("fetch", "evaluate"))
    parser.add_argument("--sample", type=Path, default=Path("output/openalex_work_name_pilot"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        operation = fetch if args.command == "fetch" else evaluate
        result = operation(args.sample, args.output)
    except (OSError, ValueError, RuntimeError, ET.ParseError, requests.RequestException) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
