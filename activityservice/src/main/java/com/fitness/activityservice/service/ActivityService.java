package com.fitness.activityservice.service;

import com.fitness.activityservice.dto.ActivityRequest;
import com.fitness.activityservice.dto.ActivityResponse;
import com.fitness.activityservice.model.Activity;
import com.fitness.activityservice.repository.ActivityRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.stream.Collectors;


@Service
@RequiredArgsConstructor
@Slf4j
public class ActivityService {

    private final ActivityRepository activityRepository;
    private final UserValidationService userValidationService;
    private final RabbitTemplate rabbitTemplate;

    @Value("${rabbitmq.exchange.name}")
    private String exchange;

    @Value("${rabbitmq.routing.key}")
    private String routingKey;




    public ActivityResponse trackActivity(ActivityRequest request) {
        System.out.println("exchange : "+exchange+" routingkey "+routingKey);

        boolean isValidUser = userValidationService.validateUser(request.getUserId());
        if(!isValidUser){
            throw new RuntimeException("Invalid User : "+request.getUserId());
        }
        Activity activity = Activity.builder()
                .userId(request.getUserId())
                .type(request.getType())
                .duration(request.getDuration())
                .caloriesBurned(request.getCaloriesBurned())
                .startTime(request.getStartTime())
                .additionalMetrics(request.getAdditionalMetrics())
                .build();


        Activity savedActivity = activityRepository.save(activity);
        try{
            rabbitTemplate.convertAndSend(exchange,routingKey,savedActivity);
        }
        catch(Exception e){
            log.error("Failed to publish acitvity to RabbitMQ",e);
        }

        return mapToResponse(savedActivity);

    }

    private ActivityResponse mapToResponse(Activity acitivity){

        ActivityResponse activityResponse = new ActivityResponse();

        activityResponse.setId(acitivity.getId());
        activityResponse.setUserId(acitivity.getUserId());
        activityResponse.setType(acitivity.getType());
        activityResponse.setDuration(acitivity.getDuration());
        activityResponse.setCaloriesBurned(acitivity.getCaloriesBurned());
        activityResponse.setStartTime(acitivity.getStartTime());
        activityResponse.setAdditionalMetrics(acitivity.getAdditionalMetrics());
        activityResponse.setCreatedAt(acitivity.getCreatedAt());
        activityResponse.setUpdatedAt(acitivity.getUpdatedAt());


        return activityResponse;
    }

    public List<ActivityResponse> getUserActivities(String userId) {
        List<Activity> activities=activityRepository.findByUserId(userId);
        return activities.stream()
                            .map(this:: mapToResponse)
                            .collect(Collectors.toList());
    }

    public ActivityResponse getActivityById(String activityId) {
        Activity activity=activityRepository.findById(activityId).orElseThrow(()-> new RuntimeException());
        return mapToResponse(activity);

    }


}
