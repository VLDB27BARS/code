"""Coding layout shared by dataset tools and codec clients."""

HIERARCHICAL_LAYOUT = "hierarchical_data_only_v1"
LEGACY_LAYOUT = "full_product_v1"


def hierarchical(parameters):
    layout = parameters.get("layout", LEGACY_LAYOUT)
    if layout not in (LEGACY_LAYOUT, HIERARCHICAL_LAYOUT):
        raise ValueError("Unknown coding layout")
    return layout == HIERARCHICAL_LAYOUT


def block_count(parameters):
    width = parameters["k1"] + parameters["m1"]
    bottom_width = parameters["k1"] if hierarchical(parameters) else width
    return parameters["k2"] * width + parameters["m2"] * bottom_width


def coordinates(parameters):
    width = parameters["k1"] + parameters["m1"]
    return [(r, c) for r in range(parameters["k2"] + parameters["m2"])
            for c in range(parameters["k1"] if hierarchical(parameters) and r >= parameters["k2"] else width)]


def block_index(parameters, coordinate):
    r, c = coordinate["row"], coordinate["column"]
    width = parameters["k1"] + parameters["m1"]
    bottom_width = parameters["k1"] if hierarchical(parameters) else width
    if not 0 <= r < parameters["k2"] + parameters["m2"] or not 0 <= c < (width if r < parameters["k2"] else bottom_width):
        raise ValueError("Block coordinate is outside the coding layout")
    if r < parameters["k2"]:
        return r * width + c
    return parameters["k2"] * width + (r - parameters["k2"]) * bottom_width + c


def codec_parameters(coding):
    result = {key: coding[key] for key in ("k1", "m1", "k2", "m2", "chunk_bytes")}
    if hierarchical(coding):
        result["layout"] = HIERARCHICAL_LAYOUT
    return result


def profile_id(parameters):
    return "hrkv-rs-gf8-data-only-v2" if hierarchical(parameters) else "hrkv-rs-gf8-full-v2"
