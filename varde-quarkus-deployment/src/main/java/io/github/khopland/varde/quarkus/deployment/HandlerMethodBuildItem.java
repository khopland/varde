package io.github.khopland.varde.quarkus.deployment;

import io.github.khopland.varde.quarkus.runtime.HandlerMethod;

import io.quarkus.builder.item.MultiBuildItem;
import org.jboss.jandex.AnnotationInstance;
import org.jboss.jandex.ClassInfo;
import org.jboss.jandex.MethodInfo;

/** A method of a bean with one of Varde's annotations, which has been checked. */
final class HandlerMethodBuildItem extends MultiBuildItem {
    /** The class of the bean, which may have the method from a superclass. */
    final ClassInfo bean;
    final MethodInfo info;
    final AnnotationInstance annotation;
    final HandlerMethod method;

    HandlerMethodBuildItem(ClassInfo bean, MethodInfo info, AnnotationInstance annotation, HandlerMethod method) {
        this.bean = bean;
        this.info = info;
        this.annotation = annotation;
        this.method = method;
    }
}
