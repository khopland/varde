package com.example.kotlinquickstart

import org.springframework.boot.SpringApplication
import org.springframework.boot.autoconfigure.SpringBootApplication

@SpringBootApplication
class KotlinQuickstartApplication

fun main(args: Array<String>) {
    SpringApplication.run(KotlinQuickstartApplication::class.java, *args)
}
