"""Run: python -m unittest discover scripts   (needs requests and awk)"""
import subprocess
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

import fetch_annotations
import run_busco_analysis


class FetchAll(unittest.TestCase):
    def fetch(self, *pages):
        with mock.patch.object(fetch_annotations, 'fetch_json', side_effect=pages):
            return fetch_annotations.fetch_all('url', 'things')

    def test_joins_pages(self):
        self.assertEqual(self.fetch({'total': 3, 'results': [1, 2]},
                                    {'total': 3, 'results': [3]}), [1, 2, 3])

    def test_incomplete_listing_exits(self):
        first = {'total': 3, 'results': [1, 2]}
        for second in (None, {'total': 3, 'results': []}):
            with self.subTest(second=second), self.assertRaises(SystemExit) as e:
                self.fetch(first, second)
            self.assertEqual(e.exception.code, 1)


class Download(unittest.TestCase):
    def download(self, *outcomes):
        with mock.patch('urllib.request.urlretrieve', side_effect=outcomes) as get, \
                mock.patch('time.sleep'):
            ok, _ = run_busco_analysis.download_file('url', 'dest')
        return ok, get.call_count

    def test_retries(self):
        down = urllib.error.URLError('unreachable')
        missing = urllib.error.HTTPError('url', 404, 'Not Found', {}, None)
        self.assertEqual(self.download(down, TimeoutError(), None), (True, 3))
        self.assertEqual(self.download(down, down, down), (False, 3))
        self.assertEqual(self.download(missing), (False, 1))


class CleanGff(unittest.TestCase):
    def test_drops_only_circular_sequences(self):
        def row(seq, kind, attrs):
            return '\t'.join([seq, 'x', kind, '1', '9', '.', '+', '.', attrs]) + '\n'
        nuclear = row('chr1', 'region', 'ID=r1') + row('chr1', 'mRNA', 'ID=t1;Parent=g1')
        organelle = row('NC_1', 'region', 'ID=r2;Is_circular=true;Name=MT') + row('NC_1', 'gene', 'ID=g2')
        out = subprocess.run(['awk', '-f', str(Path(__file__).with_name('clean_gff.awk'))],
                             input=nuclear + organelle, capture_output=True, text=True, check=True)
        self.assertEqual(out.stdout, nuclear)


class Resurrect(unittest.TestCase):
    def test_one_retry_row_per_annotation(self):
        with tempfile.TemporaryDirectory() as d:
            giveup, retry = Path(d, 'giveup'), Path(d, 'retry')
            giveup.write_text('id\nA\t1\tcrash\nA\t2\tcrash\nA\t3\tcrash\n'
                              'B\t1\tcrash\nB\t2\tcrash\nC\t1\tother\n')
            retry.write_text('id\n')
            subprocess.run(['bash', str(Path(__file__).with_name('resurrect_error_pattern.sh')),
                            str(giveup), str(retry), 'crash'], check=True)
            self.assertEqual(retry.read_text(), 'id\nA\t1\tcrash\nB\t1\tcrash\n')
            self.assertEqual(giveup.read_text(), 'id\nC\t1\tother\n')


if __name__ == '__main__':
    unittest.main()
