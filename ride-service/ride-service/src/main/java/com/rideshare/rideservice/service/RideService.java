package com.rideshare.rideservice.service;

import com.rideshare.rideservice.dto.RideRequest;
import com.rideshare.rideservice.dto.RideResponse;
import com.rideshare.rideservice.event.RideRequestedEvent;
import com.rideshare.rideservice.model.Ride;
import com.rideshare.rideservice.model.RideStatus;
import com.rideshare.rideservice.repository.RideRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@Slf4j
@RequiredArgsConstructor
public class RideService {

    private final RideRepository rideRepository;
    private final KafkaTemplate<String, RideRequestedEvent> kafkaTemplate;

    private static final String RIDE_REQUESTED_TOPIC = "ride_requested";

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
        ride.setEstimatedFare(calculateEstimateFare(request));

        Ride savedRide = rideRepository.save(ride);

        //Step: 2 Publish Event to Kafka
        // Matching service will consume this and find nearest driver

        RideRequestedEvent event = new  RideRequestedEvent();
        savedRide.setId(savedRide.getId());
        savedRide.setRiderId(savedRide.getRiderId());
        savedRide.setPickupLatitude(savedRide.getPickupLatitude());
        savedRide.setPickupLongitude(savedRide.getPickupLongitude());
        savedRide.setDropLatitude(savedRide.getDropLatitude());
        savedRide.setDropLongitude(savedRide.getDropLongitude());
        savedRide.setDropAddress(savedRide.getDropAddress());
        savedRide.setPickupAddress(savedRide.getPickupAddress());


        kafkaTemplate.send(RIDE_REQUESTED_TOPIC, savedRide.getId(), event);
        log.info("Ride Request Sent to Kafka for ride: {}", savedRide.getId());

        //update status to MATCHING
        savedRide.setStatus(RideStatus.MATCHING);
        rideRepository.save(savedRide);

        return mapToResponse(savedRide);
    }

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

}
