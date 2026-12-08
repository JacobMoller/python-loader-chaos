-- Every tagging as one row: image, tagset, value. Works on the ground-truth and the pipeline database.
SELECT m.file_uri, s.name AS tagset,
       COALESCE(a.name, ts.name::text, n.name::text) AS value
FROM taggings tg
JOIN medias m ON m.id = tg.object_id
JOIN tags t ON t.id = tg.tag_id
JOIN tagsets s ON s.id = t.tagset_id
LEFT JOIN alphanumerical_tags a ON a.id = t.id
LEFT JOIN timestamp_tags ts ON ts.id = t.id
LEFT JOIN numerical_tags n ON n.id = t.id
ORDER BY m.file_uri, s.name, value;
