package com.payguard.common.transaction;

import lombok.Builder;

/** Latitude/longitude where a transaction was initiated. */
@Builder
public record GeoPoint(double lat, double lon) {
}
