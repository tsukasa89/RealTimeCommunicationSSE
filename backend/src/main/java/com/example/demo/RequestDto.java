package com.example.demo;

import lombok.Data;
import lombok.ToString;

/** リクエスト DTO */
@Data
@ToString
class RequestDto {

    /** ユーザーID */
    private String userId;
    /** メッセージ */
    private String message;
}
