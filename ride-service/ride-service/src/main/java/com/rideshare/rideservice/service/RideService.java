package com.rideshare.rideservice.service;

import com.rideshare.rideservice.dto.RideRequest;
import com.rideshare.rideservice.dto.RideResponse;
import com.rideshare.rideservice.event.RideRequestedEvent;
import com.rideshare.rideservice.model.Ride;
import com.rideshare.rideservice.model.RideStatus;
import com.rideshare.rideservice.repository.RideRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.List;
import java.util.stream.Collectors;

@Service
@Slf4j
@RequiredArgsConstructor
public class RideService {

    private final RideRepository rideRepository;
    private final KafkaTemplate<String, RideRequestedEvent> kafkaTemplate;

    private static final String RIDE_REQUESTED_TOPIC = "ride.requested";

    /*
    * Create ride in DB with REQUESTED status
    * */

    public RideResponse requestRide(RideRequest rideRequest) {
        log.info("New Ride Request Received from rider: {}", rideRequest.getRiderId());

        //Step1  save ride to Database
        Ride ride = new Ride();
        ride.setRiderId(rideRequest.getRiderId());
        ride.setPickupLatitude(rideRequest.getPickupLatitude());
        ride.setPickupLongitude(rideRequest.getPickupLongitude());
        ride.setPickupAddress(rideRequest.getPickupAddress());
        ride.setDropLatitude(rideRequest.getDropLatitude());
        ride.setDropLongitude(rideRequest.getDropLongitude());
        ride.setDropAddress(rideRequest.getDropAddress());
        ride.setStatus(RideStatus.REQUESTED);
        ride.setEstimatedFare(calculateEstimateFare(rideRequest));

        Ride savedRide = rideRepository.save(ride);

        //Step: 2 Publish Event to Kafka
        // Matching service will consume this and find nearest driver

        RideRequestedEvent event = new  RideRequestedEvent();
        event.setRideId(savedRide.getId());
        event.setRiderId(savedRide.getRiderId());
        event.setPickupLatitude(savedRide.getPickupLatitude());
        event.setPickupLongitude(savedRide.getPickupLongitude());
        event.setDropLatitude(savedRide.getDropLatitude());
        event.setDropLongitude(savedRide.getDropLongitude());
        event.setDropAddress(savedRide.getDropAddress());
        event.setPickupAddress(savedRide.getPickupAddress());


        // Step 3: Publish event
        kafkaTemplate.send(
                RIDE_REQUESTED_TOPIC,
                savedRide.getId(),
                event
        ).whenComplete((result, exception) -> {
            if (exception != null) {
                log.error("Failed to publish ride event", exception);
            } else {
                log.info("Ride event published successfully. Ride ID: {}",
                        savedRide.getId());
            }
        });
        log.info("Ride Request Sent to Kafka for ride: {}", savedRide.getId());

        //update status to MATCHING
        savedRide.setStatus(RideStatus.MATCHING);
        rideRepository.save(savedRide);

        return mapToResponse(savedRide);
    }

    //this will be called by another service
    public void updateRideWithDriver(String rideId, String driverId) {
        Ride ride = rideRepository.findById(rideId)
                .orElseThrow(() -> new RuntimeException("Ride not found!"));
        ride.setDriverId(driverId);
        ride.setStatus(RideStatus.ACCEPTED);
        rideRepository.save(ride);
    }

    public RideResponse mapToResponse(Ride ride) {
        RideResponse response = new RideResponse();
        response.setId(ride.getId());
        response.setRiderId(ride.getRiderId());
        response.setDriverId(ride.getDriverId());
        response.setPickupAddress(ride.getPickupAddress());
        response.setDropAddress(ride.getDropAddress());
        response.setPickupLatitude(ride.getPickupLatitude());
        response.setPickupLongitude(ride.getPickupLongitude());
        response.setDropLatitude(ride.getDropLatitude());
        response.setDropLongitude(ride.getDropLongitude());
        response.setStatus(ride.getStatus());
        response.setEstimatedFare(ride.getEstimatedFare());
        response.setPickupAddress(ride.getPickupAddress());
        response.setDropAddress(ride.getDropAddress());
        response.setPickupLatitude(ride.getPickupLatitude());
        response.setDropLongitude(ride.getDropLongitude());
        response.setDropLatitude(ride.getDropLatitude());
        response.setDropLongitude(ride.getDropLongitude());
        return response;
    }

    public @Nullable RideResponse startRide(String rideId) {
        Ride ride = rideRepository.findById(rideId)
                .orElseThrow(() -> new RuntimeException("Ride not found!"));
        if(ride.getStatus() != RideStatus.ACCEPTED) {
            throw new RuntimeException("Ride cannot be started! Current Status: {}" + ride.getStatus());
        }

        ride.setStatus(RideStatus.RIDE_STARTED);
        ride.setStartedAt(LocalDateTime.now());
        rideRepository.save(ride);

        return mapToResponse(ride);
    }

    public @Nullable RideResponse completeRide(String rideId) {
        Ride ride = rideRepository.findById(rideId)
                .orElseThrow(() -> new RuntimeException("Ride not found!"));

        if(ride.getStatus() != RideStatus.RIDE_STARTED) {
            throw new RuntimeException("Ride cannot be completed! Current Status: {}" + ride.getStatus());
        }

        ride.setStatus(RideStatus.COMPLETED);
        ride.setCompletedAt(LocalDateTime.now());
        ride.setActualFare(ride.getEstimatedFare());
        rideRepository.save(ride);

        return mapToResponse(ride);
    }

    public @Nullable RideResponse cancelRide(String rideId) {
        Ride ride = rideRepository.findById(rideId)
                .orElseThrow(() -> new RuntimeException("Ride not found!"));

        if(ride.getStatus() != RideStatus.RIDE_STARTED) {
            throw new RuntimeException("Ride cannot be cancelled! Current Status: {}" + ride.getStatus());
        }

        ride.setStatus(RideStatus.CANCELLED);
        rideRepository.save(ride);
        return mapToResponse(ride);
    }

    public @Nullable RideResponse getRideById(String rideId) {
        Ride ride = rideRepository.findById(rideId)
                .orElseThrow(() -> new RuntimeException("Ride not found!"));

        return mapToResponse(ride);
    }

    public @Nullable List<RideResponse> getRidesByRider(String riderId) {
        return rideRepository.findByRiderIdOrderByCreatedAtDesc(riderId)
                .stream()
                .map(this::mapToResponse)
                .collect(Collectors.toList());
    }

    private double calculateEstimateFare(RideRequest request) {
        // simplified Haversine distance calculation
        double lat1 = Math.toRadians(request.getPickupLatitude());
        double lon1 = Math.toRadians(request.getPickupLongitude());
        double lat2 = Math.toRadians(request.getDropLatitude());
        double lon2 = Math.toRadians(request.getDropLongitude());

        double latDiff = lat2 - lat1;
        double lonDiff = lon2 - lon1;

        double a = Math.pow(Math.sin(latDiff / 2), 2)
                + Math.cos(lat1) * Math.cos(lat2)
                * Math.pow(Math.sin(lonDiff / 2), 2);

        double c = 2 * Math.asin(Math.sqrt(a));
        double distanceKm = 6371 * c;

        //Base fare: 50Rs + 12Rs, perKm
        double fare = 50 + (distanceKm * 12);
        return Math.round(fare * 100.0) / 100.0;
    }
}
