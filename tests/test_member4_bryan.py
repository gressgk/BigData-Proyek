import json
from src.dashboard.data_adapter import DataAdapter

def test_bryan_snapshot():
    a = DataAdapter(use_bryan=True)
    assert a.batch_summary().data == {'revenue_cents':1054739601,'aov_cents':13666,'total_orders':77182,'items_sold':88300}
    assert a.batch_validation().data['status'] == 'PASS'
    for key in ('monthly','category','regional'):
        r=a.batch_table(key)
        assert r.ok
        assert int(r.data.revenue_cents.sum()) == 1054739601
        assert 'items_sold' not in r.data
    assert not a.batch_table('product').ok
    assert not a.batch_table('segment').ok

def test_pipeline_json_preferred_and_malformed(tmp_path):
    p=tmp_path/'outputs/batch';p.mkdir(parents=True)
    (p/'historical_metrics.json').write_text('{"currency":"USD","data_scope":"historical","source":"Hadoop","summary":{}}')
    assert not DataAdapter(tmp_path).batch_summary().ok

def test_snapshot_not_mock():
    a=DataAdapter(use_bryan=True)
    assert not a.use_mock
    assert a.streaming_dir != a.mock/'streaming'

def test_money():
    assert DataAdapter.to_cents(136.66)==13666
    import pytest
    with pytest.raises(ValueError): DataAdapter.to_cents(0.001)
