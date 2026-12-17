import importlib.util
import pathlib
import tempfile
import unittest
BASE=pathlib.Path(__file__).resolve().parents[2]
spec=importlib.util.spec_from_file_location('audit',BASE/'tools/convergence/inventory_bastion.py')
audit=importlib.util.module_from_spec(spec);spec.loader.exec_module(audit)
class TestInventory(unittest.TestCase):
    def test_mask_ignores_literals_comments_and_function_body(self):
        src="""-- CREATE TABLE bad(x int);
CREATE TABLE x(id UUID PRIMARY KEY, detail TEXT DEFAULT 'private; not to be exported');
CREATE OR REPLACE FUNCTION test() RETURNS trigger AS $body$ BEGIN CREATE INDEX hidden ON x(id); END; $body$ LANGUAGE plpgsql;
"""
        d=audit.inspect_ddl({'0001.sql':src})
        self.assertEqual(list(d['tables']),['x'])
        self.assertEqual(d['ddl_declaration_counts']['index'],0)
        self.assertEqual(d['ddl_declaration_counts']['function'],1)
        self.assertEqual(d['tables']['x']['create'],'0001.sql:2')
        self.assertNotIn('private',str(d))
    def test_compound_and_partial_unique_not_simple(self):
        d=audit.inspect_ddl({'x.sql':"CREATE TABLE foo (a UUID REFERENCES parent(id) ON DELETE SET NULL, b NUMERIC(18,5), PRIMARY KEY(a,b)); CREATE UNIQUE INDEX uq ON foo(a,b) WHERE b IS NOT NULL;"})
        t=d['tables']['foo']
        self.assertEqual(t['declared_column_types'],{'a':'UUID','b':'NUMERIC'})
        self.assertEqual(t['declaration_counts']['multi_column_pk'],1)
        self.assertTrue(t['indexes'][0]['partial'] and t['indexes'][0]['unique'])
        self.assertEqual(t['foreign_targets'],['parent'])
    def test_add_and_unsupported_ddl_are_visible(self):
        d=audit.inspect_ddl({'x.sql':'CREATE TABLE t(id INT); ALTER TABLE t ADD COLUMN IF NOT EXISTS scopes TEXT[], ALTER COLUMN id SET DEFAULT 5; CREATE POLICY new_policy ON t;'})
        self.assertEqual(d['tables']['t']['declared_column_types']['scopes'],'TEXT[]')
        self.assertTrue(d['tables']['t']['other_ddl'])
        self.assertTrue(d['unclassified_statement_origins'])
    def test_runtime_indicators_no_source_text(self):
        d=audit.scan_queries({'apps/api/src/mock.ts':"SELECT 1;\nFOR UPDATE SKIP LOCKED; -- confidential"})
        self.assertEqual(d['SKIP_LOCKED'],{'apps/api/src/mock.ts':[2]})
        self.assertNotIn('confidential',str(d))
    def test_unclosed_dollar_body_and_bad_revision_fail(self):
        with self.assertRaises(ValueError):audit.masked_sql('SELECT $body$oops')
        with self.assertRaises(ValueError):audit.tracked(pathlib.Path('.'),'main')
if __name__=='__main__':unittest.main()
