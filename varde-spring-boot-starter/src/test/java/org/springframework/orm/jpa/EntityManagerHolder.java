package org.springframework.orm.jpa;

/**
 * Minimal test stub matching Spring ORM's {@code EntityManagerHolder} class name so
 * {@code VardeCommitTransaction}'s fail-fast JPA guard can be tested without adding a
 * {@code spring-orm} or {@code jakarta.persistence} dependency to {@code varde-spring-boot-starter}.
 */
public class EntityManagerHolder {
}
