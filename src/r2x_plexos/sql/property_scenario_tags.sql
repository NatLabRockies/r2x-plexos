WITH properties AS (
    ${property_query}
),
scenario_tags AS (
    SELECT tag.data_id, scenario.name
    FROM t_tag AS tag
    JOIN t_object AS scenario ON scenario.object_id = tag.object_id
    JOIN t_class AS class ON class.class_id = scenario.class_id
    WHERE class.name = 'Scenario'
)
SELECT properties.*, scenario_tags.name AS tagged_scenario_name
FROM properties
LEFT JOIN scenario_tags ON scenario_tags.data_id = properties._data_id
