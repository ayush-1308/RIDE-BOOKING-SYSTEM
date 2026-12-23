package com.rideshare.locationservice.service;

import com.rideshare.locationservice.dto.DriverLocationRequest;
import com.rideshare.locationservice.dto.NearByDriverResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.data.geo.*;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

@Service
@Slf4j
@RequiredArgsConstructor
public class LocationService {

    private final RedisTemplate<String, String> redisTemplate;
    //Redis key for all driver location
    private static final String DRIVERS_GEO_KEY = "drivers:locations";

    /*
    * Update driver location in redis
    * Called every 3 second by driver's phone
    * Maps to Redis GEOADD command
    */

    public void updateDriverLocation(DriverLocationRequest driverLocationRequest) {
        log.info("Updating location for driver:{}", driverLocationRequest.getDriverId());
        try {
            //IMPORTANT: longitude first and latitude second
            Point driverPoint = new Point(
                    driverLocationRequest.getLongitude(),
                    driverLocationRequest.getLatitude()
            );
            testRedis();
            // this method gives access to all geospatial methods in java
            redisTemplate.opsForGeo().add(
                    DRIVERS_GEO_KEY,
                    driverPoint,
                    driverLocationRequest.getDriverId()
            );

            log.info("location updated for driver: {}", driverLocationRequest.getDriverId());
        } catch (Exception e) {
            log.error("Error updating location for driver:{}", driverLocationRequest.getDriverId(), e);
        }

    }

    public void testRedis() {

        redisTemplate.opsForValue().set("test:key", "Hello Redis");

        String value = redisTemplate.opsForValue().get("test:key");

        log.info("Redis test value: {}", value);

        log.info("Redis connection: {}",
                redisTemplate.getConnectionFactory()
                        .getConnection()
                        .ping());
    }

    /*
    * Find nearby drivers within given radius
    * Called by matching Services on ride request
    * Maps to Redis FEORADIUS cmd
    * */
    public @Nullable List<NearByDriverResponse> findNearbyDrivers(double latitude, double longitude, double radius) {
        log.info("Finding nearby drivers for driver: lat: {}, long: {}", latitude, longitude);

        Circle searchArea = new Circle(
                new Point(longitude, latitude),
                new Distance(radius, Metrics.KILOMETERS)
        );

        GeoResults<RedisGeoCommands.GeoLocation<String>> result =
                redisTemplate.opsForGeo().radius(DRIVERS_GEO_KEY, searchArea,
                        RedisGeoCommands.GeoRadiusCommandArgs.newGeoRadiusArgs()
                                .includeCoordinates()
                                .includeDistance()
                                .sortAscending()
                                .limit(10)
                );

        List<NearByDriverResponse> nearByDriverResponseList = new ArrayList<>();
        if(result != null) {
            result.getContent().forEach(results -> {
                RedisGeoCommands.GeoLocation<String> location = results.getContent();
                nearByDriverResponseList.add(new NearByDriverResponse(
                        location.getName(),
                        location.getPoint().getY(),
                        location.getPoint().getX(),
                        results.getDistance().getValue()
                ));
            });

            log.info("nearby drivers found: {}", nearByDriverResponseList);
        }
        return nearByDriverResponseList;
    }

    /*
    * Remove driver when they go offline
    * Maps to redis ZREM command
    * */

    public void removeDriver(String driverId) {
        log.info("Removing driver:{}", driverId);
        redisTemplate.opsForGeo().remove(DRIVERS_GEO_KEY, driverId);
    }
}
