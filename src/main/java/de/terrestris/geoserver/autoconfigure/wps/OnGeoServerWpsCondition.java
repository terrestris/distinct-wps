/* Copyright 2026-present terrestris GmbH & Co. KG
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package de.terrestris.geoserver.autoconfigure.wps;

import org.springframework.boot.autoconfigure.condition.ConditionOutcome;
import org.springframework.boot.autoconfigure.condition.SpringBootCondition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;

import java.util.stream.Stream;

/**
 * Matches in the GeoServer Cloud services where the WPS processes are needed. The wps service runs them, and the
 * webui service lists them in its WPS security page.
 */
class OnGeoServerWpsCondition extends SpringBootCondition {

  @Override
  public ConditionOutcome getMatchOutcome(ConditionContext context, AnnotatedTypeMetadata metadata) {
    Environment env = context.getEnvironment();
    boolean enabled = Stream.of("wps", "webui").anyMatch(s -> isEnabled(s, env));
    return new ConditionOutcome(enabled, "GeoServer wps or webui service enabled: " + enabled);
  }

  private static boolean isEnabled(String service, Environment env) {
    // GeoServer Cloud up to 3.0.2, and explicit override in later versions
    Boolean flag = env.getProperty("geoserver.service." + service + ".enabled", Boolean.class);
    if (flag != null) {
      return flag;
    }
    // GeoServer Cloud 3.0.3+
    return Stream.of(env.getProperty("geoserver.services", "").split(","))
      .map(String::trim)
      .anyMatch(s -> s.equalsIgnoreCase(service) || s.equalsIgnoreCase("all"));
  }

}
