#!/usr/bin/env python3
"""
Fetch annotation data from AnnoTrEive API and generate TSV output.
"""
import requests
import sys
import csv
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

ANNOTATIONS_API = "https://genome.crg.es/annotrieve/api/v0/annotations"
ASSEMBLIES_API = "https://genome.crg.es/annotrieve/api/v0/assemblies"
# Annotrieve's placeholder for files not mirrored yet, e.g.
# http://localhost/annotrieve/pending/GCA_013076305.1
PENDING_URL = "/annotrieve/pending/"


def fetch_json(url):
    """Fetch JSON data from URL with error handling."""
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to fetch {url}: {e}")
        return None


def fetch_all(api_url, name):
    """Fetch every page of an API listing. Exits if the listing is incomplete:
    cleanup_stale.py deletes results for annotations missing from the TSV."""
    items = []
    limit = 1000

    while True:
        data = fetch_json(f"{api_url}?offset={len(items)}&limit={limit}")
        if not data:
            logger.error(f"Failed to fetch {name} data")
            sys.exit(1)

        items.extend(data['results'])
        total = data['total']
        logger.info(f"Fetched {len(items)}/{total} {name}")

        if len(items) >= total:
            break
        if not data['results']:
            logger.error(f"Got only {len(items)} of {total} {name}")
            sys.exit(1)

    if not items:
        logger.error(f"No {name} found in API response")
        sys.exit(1)
    return items


def main():
    """Main function to fetch annotations and generate TSV."""
    assemblies_dict = {a.get('assembly_accession', ''): a.get('download_url', '')
                       for a in fetch_all(ASSEMBLIES_API, 'assemblies')
                       if a.get('assembly_accession')}
    all_annotations = fetch_all(ANNOTATIONS_API, 'annotations')

    # Generate TSV
    output_file = "annotations.tsv"
    with open(output_file, 'w', newline='') as tsvfile:
        writer = csv.writer(tsvfile, delimiter='\t', lineterminator='\n')
        
        # Write header
        writer.writerow(['annotation_id', 'annotation_url', 'assembly_url'])
        
        # Process each annotation
        missing_assemblies = set()
        not_ready = 0
        for idx, annotation in enumerate(all_annotations, 1):
            annotation_id = annotation.get('annotation_id', '')
            
            # Get annotation URL from source_file_info
            annotation_url = ''
            if 'source_file_info' in annotation and 'url_path' in annotation['source_file_info']:
                annotation_url = annotation['source_file_info']['url_path']
            
            # Look up assembly URL from pre-built dictionary
            assembly_accession = annotation.get('assembly_accession', '')
            assembly_url = assemblies_dict.get(assembly_accession, '')
            
            # Track missing assemblies for reporting
            if assembly_accession and not assembly_url:
                missing_assemblies.add(assembly_accession)
            
            # Skip annotations whose files are not downloadable yet (empty URL or
            # Annotrieve placeholder); they are picked up once the URL is real
            if not annotation_url or not assembly_url or PENDING_URL in annotation_url or PENDING_URL in assembly_url:
                not_ready += 1
                continue

            # Write row
            writer.writerow([annotation_id, annotation_url, assembly_url])

            if idx % 1000 == 0:
                logger.info(f"Processed {idx}/{len(all_annotations)} annotations...")

    if missing_assemblies:
        logger.warning(f"Could not find assembly URLs for {len(missing_assemblies)} assemblies")
    if not_ready:
        logger.warning(f"Skipped {not_ready} annotations with empty or pending URLs")

    logger.info(f"Successfully generated {output_file} with {len(all_annotations) - not_ready} annotations")


if __name__ == "__main__":
    main()
