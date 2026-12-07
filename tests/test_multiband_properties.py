"""Tests for multi-band property support."""

from typing import cast

from r2x_core import DataFile, DataStore, PluginContext, System
from r2x_plexos import PLEXOSConfig, PLEXOSParser, PLEXOSPropertyValue, scenario_priority
from r2x_plexos.exporter import PLEXOSExporter
from r2x_plexos.models.generator import PLEXOSGenerator


def test_heat_rate_multi_band_no_priority():
    """Test that multi-banded Heat Rate returns dict of all bands without scenario priority."""
    heat_rate_prop = PLEXOSPropertyValue.from_records(
        [
            {"band": 1, "value": 10.0},
            {"band": 2, "value": 11.0},
            {"band": 3, "value": 12.0},
            {"band": 4, "value": 13.0},
        ],
        units="GJ/MWh",
    )

    gen = PLEXOSGenerator(name="ThermalGen1", heat_rate=heat_rate_prop)  # ty: ignore[invalid-argument-type]

    result = gen.heat_rate

    assert isinstance(result, dict)
    assert result == {1: 10.0, 2: 11.0, 3: 12.0, 4: 13.0}

    assert isinstance(gen.__dict__["heat_rate"], PLEXOSPropertyValue)
    assert gen.get_property_value("heat_rate").get_bands() == [1, 2, 3, 4]


def test_heat_rate_single_band_returns_value():
    """Test that single-band Heat Rate returns float value, not dict."""
    heat_rate_prop = PLEXOSPropertyValue.from_records(
        [{"band": 1, "value": 10.5}],
        units="GJ/MWh",
    )

    gen = PLEXOSGenerator(name="ThermalGen2", heat_rate=heat_rate_prop)  # ty: ignore[invalid-argument-type]

    result = gen.heat_rate

    assert isinstance(result, float)
    assert result == 10.5


def test_heat_rate_multi_band_with_priority():
    """Test that multi-band property with scenario priority returns single value."""
    heat_rate_prop = PLEXOSPropertyValue.from_records(
        [
            {"scenario": "Base", "band": 1, "value": 10.0},
            {"scenario": "Base", "band": 2, "value": 11.0},
            {"scenario": "High", "band": 1, "value": 12.0},
            {"scenario": "High", "band": 2, "value": 13.0},
        ],
        units="GJ/MWh",
    )

    gen = PLEXOSGenerator(name="ThermalGen3", heat_rate=heat_rate_prop)  # ty: ignore[invalid-argument-type]

    with scenario_priority({"Base": 1, "High": 2}):
        result = gen.heat_rate
        assert isinstance(result, float)
        assert result == 12.0  # High scenario, band 1 (default band)


def test_has_bands_method():
    """Test that has_bands() correctly identifies multi-band properties."""
    multi_band_prop = PLEXOSPropertyValue.from_records(
        [
            {"band": 1, "value": 10.0},
            {"band": 2, "value": 11.0},
            {"band": 3, "value": 12.0},
        ],
        units="GJ/MWh",
    )
    assert multi_band_prop.has_bands() is True

    single_band_prop = PLEXOSPropertyValue.from_records(
        [{"band": 1, "value": 10.0}],
        units="GJ/MWh",
    )
    assert single_band_prop.has_bands() is False

    default_prop = PLEXOSPropertyValue.from_records(
        [{"value": 10.0}],
        units="GJ/MWh",
    )
    assert default_prop.has_bands() is False


def test_parser_multiband_heat_rate(db_thermal_gen_multiband, tmp_path):
    db = db_thermal_gen_multiband

    xml_path = tmp_path / "multiband.xml"
    db.to_xml(xml_path)

    config = PLEXOSConfig(model_name="Base", horizon_year=2024)
    data_file = DataFile(name="xml_file", fpath=xml_path)
    store = DataStore(path=tmp_path)
    store.add_data([data_file], overwrite=True)

    ctx = PluginContext(config=config, store=store)
    parser = cast(PLEXOSParser, PLEXOSParser.from_context(ctx))
    parser.db = db

    result = parser.run()
    system = result.system
    assert system is not None

    gen = system.get_component(PLEXOSGenerator, "thermal-01")
    assert gen is not None

    heat_rate_prop = gen.get_property_value("heat_rate")
    assert heat_rate_prop is not None
    assert heat_rate_prop.has_bands() is True
    assert heat_rate_prop.get_bands() == [1, 2, 3]

    result = gen.heat_rate
    assert isinstance(result, dict)
    assert result == {1: 10.5, 2: 11.5, 3: 12.5}


def test_multiband_with_scenario_priority_no_scenarios():
    """Test that multi-band properties without scenarios return dict even with priority context."""
    # Create multi-band property without scenarios
    heat_rate_prop = PLEXOSPropertyValue.from_records(
        [
            {"band": 1, "value": 50.0},
            {"band": 2, "value": 100.0},
            {"band": 3, "value": 200.0},
            {"band": 4, "value": 400.0},
            {"band": 5, "value": 800.0},
        ],
        units="GJ/MWh",
    )

    gen = PLEXOSGenerator(name="TestGen", heat_rate=heat_rate_prop)  # ty: ignore[invalid-argument-type]

    # Set scenario priority context (simulates parser.build_system() behavior)
    with scenario_priority({"Scenario1": 1, "Scenario2": 2}):
        # Even with priority context, multi-band property without scenarios
        # should return dict of all bands, not just band 1
        result = gen.heat_rate
        assert isinstance(result, dict), f"Expected dict, got {type(result)}"
        assert result == {1: 50.0, 2: 100.0, 3: 200.0, 4: 400.0, 5: 800.0}, (
            f"Multi-band property without scenarios should return all bands even with priority context, got {result}"
        )


def test_export_preserves_equal_b2b_values_in_distinct_bands(template_db, tmp_path):
    from plexosdb import PlexosDB

    def bands(values, memo_first=False):
        return PLEXOSPropertyValue.from_records(
            [
                {"band": band, "value": value, **({"memo": "band one"} if band == 1 and memo_first else {})}
                for band, value in enumerate(values, start=1)
            ]
        )

    expected = {
        "Offer Quantity": [50.0, 50.0, 150.0],
        "Offer Price": [41.918, 45.384, 45.384],
        "Pump Bid Quantity": [50.0, 50.0, 150.0],
        "Pump Bid Price": [45.93, 42.4475, 42.4475],
    }
    system = System(name="test")
    system.add_component(
        PLEXOSGenerator(
            name="b2b",
            category="source_b2b",
            units=1,
            max_capacity=250.0,
            rating=250.0,
            offer_quantity=bands(expected["Offer Quantity"], memo_first=True),
            offer_price=bands(expected["Offer Price"]),
            pump_bid_quantity=bands(expected["Pump Bid Quantity"]),
            pump_bid_price=bands(expected["Pump Bid Price"]),
        )
    )
    exporter = cast(
        PLEXOSExporter,
        PLEXOSExporter.from_context(
            PluginContext(system=system, config=PLEXOSConfig(model_name="Base", horizon_year=2026))
        ),
    )
    exporter.db = template_db
    exporter.output_path = str(tmp_path)
    assert exporter.prepare_export().is_ok()
    assert exporter.postprocess_export().is_ok()

    db = PlexosDB.from_xml(xml_path=tmp_path / "Base_2026.xml")
    rows = db._db.fetchall(
        """
        SELECT p.name, COALESCE(b.band_id, 1), d.value,
               (SELECT COUNT(*) FROM t_tag t WHERE t.data_id = d.data_id)
        FROM t_data d
        JOIN t_property p ON p.property_id = d.property_id
        JOIN t_membership m ON m.membership_id = d.membership_id
        JOIN t_object o ON o.object_id = m.child_object_id
        LEFT JOIN t_band b ON b.data_id = d.data_id
        WHERE o.name = ? AND m.parent_class_id = 1
          AND p.name IN ('Offer Quantity', 'Offer Price', 'Pump Bid Quantity', 'Pump Bid Price')
        """,
        ("b2b",),
    )
    for property_name, values in expected.items():
        assert sorted(
            (band, float(value), tags) for name, band, value, tags in rows if name == property_name
        ) == [(band, value, 1) for band, value in enumerate(values, start=1)]
    memos = db._db.fetchall(
        """
        SELECT COALESCE(b.band_id, 1), md.value
        FROM t_memo_data md
        JOIN t_data d ON d.data_id = md.data_id
        JOIN t_property p ON p.property_id = d.property_id
        JOIN t_membership m ON m.membership_id = d.membership_id
        JOIN t_object o ON o.object_id = m.child_object_id
        LEFT JOIN t_band b ON b.data_id = d.data_id
        WHERE o.name = ? AND p.name = 'Offer Quantity'
        """,
        ("b2b",),
    )
    assert memos == [(1, "band one")]
