package com.example.demo;

import java.util.Map;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

/** 通知リクエスト DTO */
@NoArgsConstructor
@AllArgsConstructor
@Data
@ToString
public class NotifyRequestDto {

    /** ユーザーID */
    @Schema(description = "ユーザーID", example = "user01")
    private String userId;
    /** データ */
    @Schema(description = "任意のJSONオブジェクト", example = "{\"message\":\"value\"}")
    private Map<String, Object> data;
}
