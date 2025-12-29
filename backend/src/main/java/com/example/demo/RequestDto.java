package com.example.demo;

import java.util.Map;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;
import lombok.ToString;

/** リクエスト DTO */
@Data
@ToString
class RequestDto {

    /** ユーザーID */
    @Schema(description = "ユーザーID", example = "user01")
    private String userId;
    /** データ */
    @Schema(description = "任意のJSONオブジェクト", example = "{\"message\":\"value\"}")
    private Map<String, Object> data;
}
