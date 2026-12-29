package com.rideshare.matchingservice.service;

import com.rideshare.matchingservice.client.LocationServiceClient;
import com.rideshare.matchingservice.dto.NearByDriverResponse;
import com.rideshare.matchingservice.event.RideMatchedEvent;
import com.rideshare.matchingservice.event.RideRequestedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;

@Service
@Slf4j
@RequiredArgsConstructor
public class MatchingService {

    private final LocationServiceClient locationServiceClient;
    private final KafkaTemplate<String, RideMatchedEvent> kafkaTemplate;

    private static final String RIDE_MATCHED_TOPIC = "ride.matched";
    private static final double DEFAULT_SEARCH_RADIUS = 5.0;


    /*
     *main matching algo
     * called when riderequestevent is consumend from kafka
     * @param event
     *
     * Steps:
     * 1. Ask location service for nearby drivers
     */

    public void matchDriverForRide(RideRequestedEvent event) {
        List<NearByDriverResponse> nearByDrivers = locationServiceClient.getNearByDrivers(
                event.getPickupLatitude(),
                event.getPickupLongitude(),
                DEFAULT_SEARCH_RADIUS
        );

        if(nearByDrivers.isEmpty()) {
            log.warn("No drivers found for ride");
            return;
        }

        Optional<NearByDriverResponse> bestDriver = findBestDriver(nearByDrivers);
        if(bestDriver.isEmpty()) {
            log.warn("Could not find best driver for ride");
            return;
        }

        NearByDriverResponse bestDriverResponse = bestDriver.get();

        //publish ride matched event to kafka
        RideMatchedEvent rideMatchedEvent = new RideMatchedEvent(
                event.getRideId(),
                event.getRiderId(),
            bestDriverResponse.getDriverId(),
            bestDriverResponse.getLatitude(),
            bestDriverResponse.getLongitude(),
            bestDriverResponse.getDistanceInKm()
        );

        kafkaTemplate.send(RIDE_MATCHED_TOPIC, event.getRideId(), rideMatchedEvent)
                .whenComplete((result, exception) -> {
                    if (exception != null) {
                        log.error("Failed to publish ride matched event for ride {}",
                                event.getRideId(), exception);
                    } else {
                        log.info("Ride matched event published successfully. Ride ID: {}",
                                event.getRideId());
                    }
                });
    }

    private Optional<NearByDriverResponse> findBestDriver(List<NearByDriverResponse> nearByDrivers) {
        double distanceWeight = 0.7;
        double ratingWeight = 0.3;

        return nearByDrivers.stream()
                .max(Comparator.comparingDouble(driver -> {
                    double distanceScore = 1.0/(driver.getDistanceInKm() + 0.1);
                    double simulatedRating = 4.0 + Math.random();
                    return (distanceScore * distanceWeight) +
                            (simulatedRating * ratingWeight);
                }));
    }
}
