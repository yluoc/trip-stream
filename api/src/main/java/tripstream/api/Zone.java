package tripstream.api;

/** A TLC taxi zone. Placeholders (264, 265) name no place: no borough. */
public record Zone(int id, String borough, String name, String serviceZone, boolean placeholder) {}
