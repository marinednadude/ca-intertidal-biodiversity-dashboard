#!/usr/bin/env python3
"""
Multi-Repository ETL & Dashboard Updater
California Intertidal Biodiversity DNA Reference Barcoding Project

Pulls standardized 'Specimen Data' tables (.xlsx or .csv) from local paths,
raw HTTPS URLs, or remote GitHub repositories configured in repositories.json,
standardizes WoRMS taxonomic columns across schema variations, deduplicates
cross-bioblitz taxa (Species, Genera, Families, Phyla), runs QA checks, and
updates both data/dashboard_data.json and the embedded fallback in index.html.

Usage:
    python scripts/update_dashboard.py \
        --config config/repositories.json \
        --output-json data/dashboard_data.json \
        --inject-html index.html
"""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import io
import json
import logging
import os
import re
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("bioblitz_sync")

COLUMN_ALIASES: Dict[str, List[str]] = {
    "museum_id": ["Museum ID", "MuseumID", "Accession Number", "Catalog ID"],
    "field_id": ["Field ID", "Specimen ID", "FieldID", "Catalog Number"],
    "scientific_name": [
        "Scientific Name\n(link to WoRMS)",
        "Scientific Name (link to WoRMS)",
        "Scientific Name",
        "ScientificName_accepted",
        "ScientificName",
    ],
    "aphia_id": ["AphiaID (WoRMS)", "Aphia ID", "AphiaID", "AphiaID_accepted"],
    "kingdom": ["Kingdom"],
    "phylum": ["Phylum"],
    "class_name": ["Class"],
    "order": ["Order"],
    "family": ["Family"],
    "genus": ["Genus"],
    "specific_epithet": ["Specific epithet", "Species"],
    "rank": ["Rank", "Taxon Rank"],
    "specimen_count": ["Specimen Count", "Individual Count", "Count"],
    "determination": ["Determination", "Verbatim Determination"],
    "locality": ["Locality", "Verbatim StationID", "StationID"],
}


def resolve_column(df: pd.DataFrame, canonical_key: str) -> Optional[str]:
    """Find matching column name in dataframe ignoring minor whitespace/case differences."""
    candidates = COLUMN_ALIASES.get(canonical_key, [])
    norm_map = {re.sub(r"\s+", " ", str(c)).strip().lower(): c for c in df.columns}
    for cand in candidates:
        norm_cand = re.sub(r"\s+", " ", cand).strip().lower()
        if norm_cand in norm_map:
            return norm_map[norm_cand]
    return None


def fetch_source_bytes(source_cfg: Dict[str, Any], base_dir: Path) -> Tuple[bytes, str]:
    """Retrieve raw workbook/CSV bytes from local path, direct URL, or GitHub repo API."""
    src_type = source_cfg.get("type", "local").lower()
    token = os.environ.get("GITHUB_TOKEN", "").strip()

    if src_type == "local":
        rel_path = Path(source_cfg["path"])
        full_path = rel_path if rel_path.is_absolute() else (base_dir / rel_path)
        if not full_path.exists():
            # Fallback to current working directory
            alt_path = Path.cwd() / rel_path.name
            if alt_path.exists():
                full_path = alt_path
            else:
                raise FileNotFoundError(f"Local bioblitz file not found: {full_path}")
        logger.info("Reading local file: %s", full_path)
        return full_path.read_bytes(), full_path.name

    if src_type == "url":
        url = source_cfg["url"]
        logger.info("Fetching remote URL: %s", url)
        headers = {"User-Agent": "CA-Intertidal-Barcoding-Dashboard/1.0"}
        if token and "github" in url.lower():
            headers["Authorization"] = f"Bearer {token}"
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.read(), Path(url.split("?")[0]).name

    if src_type == "github":
        repo = source_cfg["repo"]
        branch = source_cfg.get("branch", "main")
        file_path = urllib.request.quote(source_cfg["file_path"])
        api_url = f"https://api.github.com/repos/{repo}/contents/{file_path}?ref={branch}"
        logger.info("Pulling from GitHub repository %s (%s): %s", repo, branch, source_cfg["file_path"])
        headers = {
            "Accept": "application/vnd.github.v3+json",
            "User-Agent": "CA-Intertidal-Barcoding-Dashboard/1.0",
        }
        if token:
            headers["Authorization"] = f"Bearer {token}"
        req = urllib.request.Request(api_url, headers=headers)
        with urllib.request.urlopen(req, timeout=60) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        if payload.get("encoding") == "base64" and payload.get("content"):
            return base64.b64decode(payload["content"]), Path(source_cfg["file_path"]).name
        download_url = payload.get("download_url")
        if not download_url:
            raise RuntimeError(f"Unable to download {file_path} from {repo}")
        dl_req = urllib.request.Request(download_url, headers=headers)
        with urllib.request.urlopen(dl_req, timeout=60) as dl_resp:
            return dl_resp.read(), Path(source_cfg["file_path"]).name

    raise ValueError(f"Unsupported source type: {src_type}")


def load_specimen_dataframe(raw_bytes: bytes, filename: str, source_cfg: Dict[str, Any]) -> pd.DataFrame:
    """Parse .xlsx/.xls or .csv into standardized canonical DataFrame."""
    lower_name = filename.lower()
    buf = io.BytesIO(raw_bytes)
    if lower_name.endswith((".xlsx", ".xls")):
        xls = pd.ExcelFile(buf)
        target_sheet = source_cfg.get("sheet_name", "Specimen Data")
        if target_sheet not in xls.sheet_names:
            target_sheet = xls.sheet_names[0]
            logger.warning("Sheet 'Specimen Data' missing in %s; falling back to '%s'", filename, target_sheet)
        df = pd.read_excel(xls, sheet_name=target_sheet)

        if source_cfg.get("apply_to_delete_sheet", False) and "toDelete" in xls.sheet_names:
            del_df = pd.read_excel(xls, sheet_name="toDelete")
            if not del_df.empty:
                del_ids = set(del_df.iloc[:, 0].dropna().astype(str).str.strip())
                fid_col = resolve_column(df, "field_id")
                if fid_col:
                    before = len(df)
                    df = df[~df[fid_col].astype(str).str.strip().isin(del_ids)].copy()
                    logger.info("Excluded %d rows listed in 'toDelete' for %s", before - len(df), filename)
    elif lower_name.endswith(".csv"):
        df = pd.read_csv(buf)
    else:
        raise ValueError(f"Unsupported file format for {filename}; expected .xlsx, .xls, or .csv")

    # Normalize canonical columns
    norm = pd.DataFrame(index=df.index)
    for key in COLUMN_ALIASES:
        col = resolve_column(df, key)
        norm[key] = df[col] if col is not None else np.nan

    # Drop completely empty trailing rows if Field ID and Determination and Scientific Name are all null
    valid_mask = (
        norm["field_id"].notna()
        | norm["scientific_name"].notna()
        | norm["determination"].notna()
    )
    norm = norm[valid_mask].copy()

    # Run QA check for potential Excel autofill sequence in specimen_count
    qa_check_autofill(norm, filename)
    return norm


def qa_check_autofill(norm: pd.DataFrame, filename: str) -> None:
    """Detect accidental spreadsheet drag-fill where Specimen Count equals Field ID numeric suffix."""
    fids = norm["field_id"].dropna().astype(str).str.extract(r"-(\d+)$")[0]
    fid_nums = pd.to_numeric(fids, errors="coerce")
    cnt_nums = pd.to_numeric(norm["specimen_count"], errors="coerce")
    matches = (fid_nums.notna()) & (cnt_nums.notna()) & (fid_nums == cnt_nums) & (cnt_nums > 30)
    if int(matches.sum()) >= 5:
        logger.warning(
            "QA Notice [%s]: Detected %d rows where 'Specimen Count' equals Field ID suffix (>30); "
            "using cataloged specimen row count (Field IDs) as primary specimen metric.",
            filename,
            int(matches.sum()),
        )


def clean_str_series(s: pd.Series) -> pd.Series:
    cleaned = s.dropna().astype(str).str.strip()
    return cleaned[(cleaned != "") & (cleaned.str.lower() != "nan")]



def build_compact_taxonomy_tree(norm: pd.DataFrame) -> List[Any]:
    """Build nested Phylum -> Family -> Genus -> Species compact tree for dashboard drill-down."""
    w = pd.DataFrame({
        "p": norm["phylum"].fillna("").astype(str).str.strip().replace("nan", ""),
        "f": norm["family"].fillna("").astype(str).str.strip().replace("nan", ""),
        "g": norm["genus"].fillna("").astype(str).str.strip().replace("nan", ""),
        "r": norm["rank"].fillna("").astype(str).str.strip().str.lower(),
        "s": norm["scientific_name"].fillna("").astype(str).str.strip().replace("nan", ""),
    })
    w["is_sp"] = (w["r"] == "species") & (w["s"] != "")
    tree: List[Any] = []
    for phy, pgrp in w[w["p"] != ""].groupby("p"):
        fam_list: List[Any] = []
        for fam, fgrp in pgrp[pgrp["f"] != ""].groupby("f"):
            gen_list: List[Any] = []
            for gen, ggrp in fgrp[fgrp["g"] != ""].groupby("g"):
                sp_list = [[sp, int(len(sgrp))] for sp, sgrp in ggrp[ggrp["is_sp"]].groupby("s")]
                sp_list.sort(key=lambda x: (-x[1], x[0]))
                gen_list.append([str(gen), int(len(ggrp)), sp_list])
            gen_list.sort(key=lambda x: (-x[1], x[0]))
            fam_list.append([str(fam), 1, int(len(fgrp)), gen_list])
        incertae = pgrp[(pgrp["f"] == "") & (pgrp["g"] != "")]
        if len(incertae) > 0:
            gen_list = []
            for gen, ggrp in incertae.groupby("g"):
                sp_list = [[sp, int(len(sgrp))] for sp, sgrp in ggrp[ggrp["is_sp"]].groupby("s")]
                sp_list.sort(key=lambda x: (-x[1], x[0]))
                gen_list.append([str(gen), int(len(ggrp)), sp_list])
            gen_list.sort(key=lambda x: (-x[1], x[0]))
            fam_list.append([f"{phy} (Family incertae sedis)", 0, int(len(incertae)), gen_list])
        fam_list.sort(key=lambda x: (-x[1], -x[2], x[0]))
        tree.append([str(phy), int(len(pgrp)), fam_list])
    tree.sort(key=lambda x: (-x[1], x[0]))
    return tree


def summarize_dataset(norm: pd.DataFrame, meta: Dict[str, Any], include_taxa_sets: bool = True) -> Dict[str, Any]:
    """Compute taxonomic richness, specimen counts, phylum distribution, and top taxa."""
    total_specimens = int(len(norm))
    determined_specimens = int(clean_str_series(norm["phylum"]).shape[0])

    rank_lower = norm["rank"].fillna("").astype(str).str.strip().str.lower()
    # Fallback: if Rank column is absent in a future repo, infer species rank from specific_epithet presence
    if (rank_lower == "").all() and norm["specific_epithet"].notna().any():
        sp_mask = clean_str_series(norm["specific_epithet"]).reindex(norm.index).notna()
    else:
        sp_mask = rank_lower == "species"

    species_set = set(clean_str_series(norm.loc[sp_mask, "scientific_name"]))
    binom_series = (
        norm.loc[sp_mask, "genus"].fillna("").astype(str).str.strip()
        + " "
        + norm.loc[sp_mask, "specific_epithet"].fillna("").astype(str).str.strip()
    ).str.strip()
    binom_set = set(binom_series[(binom_series != "") & (~binom_series.str.contains("nan", case=False))])

    genera_set = set(clean_str_series(norm["genus"]))
    families_set = set(clean_str_series(norm["family"]))
    phyla_set = set(clean_str_series(norm["phylum"]))

    # Phylum breakdown
    phy_clean = clean_str_series(norm["phylum"])
    phy_vc = phy_clean.value_counts()

    sp_valid = norm.loc[sp_mask & norm["phylum"].notna() & norm["scientific_name"].notna()].copy()
    sp_valid["_p"] = sp_valid["phylum"].astype(str).str.strip()
    sp_valid["_s"] = sp_valid["scientific_name"].astype(str).str.strip()
    sp_per_phy = sp_valid.groupby("_p")["_s"].nunique()

    gen_valid = norm.loc[norm["phylum"].notna() & norm["genus"].notna()].copy()
    gen_valid["_p"] = gen_valid["phylum"].astype(str).str.strip()
    gen_valid["_g"] = gen_valid["genus"].astype(str).str.strip()
    gen_per_phy = gen_valid.groupby("_p")["_g"].nunique()

    fam_valid = norm.loc[norm["phylum"].notna() & norm["family"].notna()].copy()
    fam_valid["_p"] = fam_valid["phylum"].astype(str).str.strip()
    fam_valid["_f"] = fam_valid["family"].astype(str).str.strip()
    fam_per_phy = fam_valid.groupby("_p")["_f"].nunique()

    phylum_breakdown = [
        {
            "phylum": str(phy),
            "specimens": int(cnt),
            "unique_species": int(sp_per_phy.get(phy, 0)),
            "unique_genera": int(gen_per_phy.get(phy, 0)),
            "unique_families": int(fam_per_phy.get(phy, 0)),
        }
        for phy, cnt in phy_vc.items()
    ]

    # Rank breakdown
    rank_disp = norm["rank"].fillna("Undetermined").astype(str).str.strip().replace("", "Undetermined")
    rank_vc = rank_disp.value_counts()
    ordered_ranks = ["Species", "Genus", "Family", "Higher", "Undetermined"]
    rank_breakdown = [
        {"rank": r, "count": int(rank_vc.get(r, 0))}
        for r in ordered_ranks
        if int(rank_vc.get(r, 0)) > 0
    ]
    for r, c in rank_vc.items():
        if r not in ordered_ranks:
            rank_breakdown.append({"rank": str(r), "count": int(c)})

    # Top 20 Families
    fdf = norm.loc[norm["family"].notna()].copy()
    fdf["_f"] = fdf["family"].astype(str).str.strip()
    fdf = fdf[fdf["_f"] != ""]
    top_families: List[Dict[str, Any]] = []
    if not fdf.empty:
        fam_agg = fdf.groupby("_f").agg(
            specimens=("field_id", "size"),
            phylum=("phylum", lambda x: str(x.dropna().iloc[0]).strip() if len(x.dropna()) else "—"),
        )
        f_sp = norm.loc[sp_mask & norm["family"].notna() & norm["scientific_name"].notna()].copy()
        f_sp["_f"] = f_sp["family"].astype(str).str.strip()
        f_sp["_s"] = f_sp["scientific_name"].astype(str).str.strip()
        fam_agg["unique_species"] = f_sp.groupby("_f")["_s"].nunique().reindex(fam_agg.index).fillna(0).astype(int)

        f_gn = norm.loc[norm["family"].notna() & norm["genus"].notna()].copy()
        f_gn["_f"] = f_gn["family"].astype(str).str.strip()
        f_gn["_g"] = f_gn["genus"].astype(str).str.strip()
        fam_agg["unique_genera"] = f_gn.groupby("_f")["_g"].nunique().reindex(fam_agg.index).fillna(0).astype(int)

        for fam_name, row in fam_agg.sort_values(["unique_species", "specimens"], ascending=False).head(20).iterrows():
            top_families.append({
                "family": str(fam_name),
                "phylum": str(row["phylum"]),
                "unique_species": int(row["unique_species"]),
                "unique_genera": int(row["unique_genera"]),
                "specimens": int(row["specimens"]),
            })

    # Top 30 Species
    sdf = norm.loc[sp_mask & norm["scientific_name"].notna()].copy()
    sdf["_s"] = sdf["scientific_name"].astype(str).str.strip()
    sdf = sdf[sdf["_s"] != ""]
    top_species: List[Dict[str, Any]] = []
    if not sdf.empty:
        sp_agg = sdf.groupby("_s").agg(
            specimens=("field_id", "size"),
            phylum=("phylum", lambda x: str(x.dropna().iloc[0]).strip() if len(x.dropna()) else "—"),
            family=("family", lambda x: str(x.dropna().iloc[0]).strip() if len(x.dropna()) else "—"),
            genus=("genus", lambda x: str(x.dropna().iloc[0]).strip() if len(x.dropna()) else "—"),
        ).sort_values("specimens", ascending=False).head(30)
        for sp_name, row in sp_agg.iterrows():
            top_species.append({
                "species": str(sp_name),
                "phylum": str(row["phylum"]),
                "family": str(row["family"]),
                "genus": str(row["genus"]),
                "specimens": int(row["specimens"]),
            })

    record = dict(meta)
    record["metrics"] = {
        "specimens_collected": total_specimens,
        "determined_specimens": determined_specimens,
        "unique_species": len(species_set),
        "unique_binomial_species": len(binom_set),
        "unique_genera": len(genera_set),
        "unique_families": len(families_set),
        "unique_phyla": len(phyla_set),
        "species_id_rate_pct": round(100.0 * int(sp_mask.sum()) / max(total_specimens, 1), 1),
    }
    record["phylum_breakdown"] = phylum_breakdown
    record["rank_breakdown"] = rank_breakdown
    record["top_families"] = top_families
    record["top_species"] = top_species
    record["taxonomy_tree"] = build_compact_taxonomy_tree(norm)

    if include_taxa_sets:
        record["taxa_sets"] = {
            "species": sorted(species_set),
            "genera": sorted(genera_set),
            "families": sorted(families_set),
            "phyla": sorted(phyla_set),
        }
    return record


def build_dashboard_payload(config_path: Path) -> Dict[str, Any]:
    cfg = json.loads(config_path.read_text(encoding="utf-8"))
    base_dir = config_path.resolve().parent.parent
    circle_width_km = float(cfg.get("circle_width_km", 50))
    circle_radius_m = int((circle_width_km / 2.0) * 1000)

    enabled_repos = [r for r in cfg.get("repositories", []) if r.get("enabled", True)]
    planned_repos = [
        {
            "id": r["id"],
            "short_name": r.get("short_name", r["name"]),
            "name": r["name"],
            "status": r.get("status", "Planned 2027"),
            "year": r.get("year", 2027),
            "date_display": r.get("date_display", "2027"),
            "host": r.get("host", ""),
            "region": r.get("region", ""),
            "lat": r["lat"],
            "lon": r["lon"],
            "repo_target": r.get("source", {}).get("repo", r.get("source", {}).get("path", "")),
        }
        for r in cfg.get("repositories", [])
        if not r.get("enabled", True)
    ]

    all_frames: List[pd.DataFrame] = []
    bioblitz_records: List[Dict[str, Any]] = []

    for repo_entry in enabled_repos:
        raw_bytes, fname = fetch_source_bytes(repo_entry["source"], base_dir)
        norm_df = load_specimen_dataframe(raw_bytes, fname, repo_entry["source"])
        norm_df["_bioblitz_id"] = repo_entry["id"]
        all_frames.append(norm_df)

        meta = {
            "id": repo_entry["id"],
            "short_name": repo_entry.get("short_name", repo_entry["name"]),
            "name": repo_entry["name"],
            "date_display": repo_entry.get("date_display", ""),
            "year": repo_entry.get("year", 2026),
            "status": repo_entry.get("status", "Completed"),
            "host": repo_entry.get("host", ""),
            "region": repo_entry.get("region", ""),
            "lat": float(repo_entry["lat"]),
            "lon": float(repo_entry["lon"]),
            "circle_diameter_km": circle_width_km,
            "circle_radius_m": circle_radius_m,
            "source_file": fname,
            "color": repo_entry.get("color", "#0284c7"),
        }
        rec = summarize_dataset(norm_df, meta, include_taxa_sets=True)
        bioblitz_records.append(rec)
        logger.info(
            "Processed %s (%s): %d specimens, %d species, %d genera, %d families, %d phyla",
            rec["name"],
            rec["id"],
            rec["metrics"]["specimens_collected"],
            rec["metrics"]["unique_species"],
            rec["metrics"]["unique_genera"],
            rec["metrics"]["unique_families"],
            rec["metrics"]["unique_phyla"],
        )

    combined_df = pd.concat(all_frames, ignore_index=True) if all_frames else pd.DataFrame(columns=list(COLUMN_ALIASES.keys()))
    combined_meta = {
        "id": "ALL",
        "short_name": "All Bioblitzes Combined",
        "name": f"All Completed Bioblitzes ({len(bioblitz_records)} Events)",
        "date_display": f"Cumulative To-Date ({len(bioblitz_records)} Completed)",
        "year": max((r["year"] for r in bioblitz_records), default=2026),
        "status": "Cumulative",
        "host": "California Intertidal Biodiversity DNA Barcoding Consortium",
        "region": "Statewide California Coastline",
        "lat": float(np.mean([r["lat"] for r in bioblitz_records])) if bioblitz_records else 35.0,
        "lon": float(np.mean([r["lon"] for r in bioblitz_records])) if bioblitz_records else -120.0,
        "circle_diameter_km": circle_width_km,
        "circle_radius_m": circle_radius_m,
        "source_file": f"Merged across {len(bioblitz_records)} repositories",
        "color": "#0f172a",
    }
    combined_rec = summarize_dataset(combined_df, combined_meta, include_taxa_sets=False)

    # Calculate taxa shared across >=2 bioblitzes
    shared_counts = {}
    for rank_key in ["species", "genera", "families", "phyla"]:
        occurrence_counter: Dict[str, int] = {}
        for rec in bioblitz_records:
            for taxon in rec["taxa_sets"][rank_key]:
                occurrence_counter[taxon] = occurrence_counter.get(taxon, 0) + 1
        shared_counts[f"shared_{rank_key}"] = sum(1 for c in occurrence_counter.values() if c >= 2)

    def _clean_cell(val: Any) -> str:
        if pd.isna(val):
            return ""
        s = str(val).strip()
        return "" if s.lower() == "nan" else s

    specimen_index: List[List[str]] = []
    available_ranks_set = set()
    for _, row in combined_df.iterrows():
        sid = _clean_cell(row.get("_bioblitz_id", ""))
        mus = _clean_cell(row.get("museum_id", ""))
        fid = _clean_cell(row.get("field_id", ""))
        rnk = _clean_cell(row.get("rank", "")) or "Undetermined"
        sci = _clean_cell(row.get("scientific_name", "")) or _clean_cell(row.get("determination", ""))
        phy = _clean_cell(row.get("phylum", ""))
        fam = _clean_cell(row.get("family", ""))
        gen = _clean_cell(row.get("genus", ""))
        loc = _clean_cell(row.get("locality", ""))
        available_ranks_set.add(rnk)
        specimen_index.append([sid, mus, fid, rnk, sci, phy, fam, gen, loc])

    return {
        "project_title": cfg.get("project_title", "California Intertidal Biodiversity DNA Reference Barcoding Project"),
        "generated_at": dt.date.today().isoformat(),
        "completed_bioblitz_count": len(bioblitz_records),
        "circle_width_km": circle_width_km,
        "circle_radius_km": circle_width_km / 2.0,
        "overlap_summary": shared_counts,
        "combined": combined_rec,
        "bioblitzes": bioblitz_records,
        "specimen_index": specimen_index,
        "available_ranks": sorted(available_ranks_set),
        "planned_2027_repositories": planned_repos,
    }


def inject_into_html(html_path: Path, payload: Dict[str, Any]) -> None:
    """Replace inline fallback JSON block inside index.html so standalone file:// stays in sync."""
    html_text = html_path.read_text(encoding="utf-8")
    json_str = json.dumps(payload, separators=(",", ":"))
    replacement = f"/* __DATA_START__ */\nwindow.EMBEDDED_DASHBOARD_DATA = {json_str};\n/* __DATA_END__ */"
    pattern = re.compile(r"/\* __DATA_START__ \*/.*?/\* __DATA_END__ \*/", re.DOTALL)
    if not pattern.search(html_text):
        raise RuntimeError(f"Data injection markers not found in {html_path}")
    updated_html = pattern.sub(lambda _: replacement, html_text, count=1)
    html_path.write_text(updated_html, encoding="utf-8")
    logger.info("Injected updated payload into %s", html_path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync California Intertidal Bioblitz repositories into dashboard.")
    parser.add_argument("--config", default="config/repositories.json", help="Path to repositories.json")
    parser.add_argument("--output-json", default="data/dashboard_data.json", help="Output path for aggregated JSON")
    parser.add_argument("--inject-html", default="index.html", help="Optional index.html path for inline data sync")
    args = parser.parse_args()

    config_path = Path(args.config)
    payload = build_dashboard_payload(config_path)

    out_json = Path(args.output_json)
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    logger.info("Wrote aggregated dashboard JSON to %s", out_json)

    if args.inject_html:
        html_path = Path(args.inject_html)
        if html_path.exists():
            inject_into_html(html_path, payload)


if __name__ == "__main__":
    main()
