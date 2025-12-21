package com.example.demo;

import lombok.Data;
import lombok.ToString;

@Data
@ToString
public class RequestDto {

    private String userId;
    private String message;
}
