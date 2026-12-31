/* Copyright 2025-present terrestris GmbH & Co. KG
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

import de.terrestris.geoserver.wps.DistinctValues;
import org.geoserver.config.GeoServer;
import org.geotools.util.logging.Logging;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;

import java.util.logging.Logger;

/**
 * Registers the distinct values process in GeoServer Cloud.
 *
 * <p>GeoServer finds the process in the {@code applicationContext.xml} file of this jar. GeoServer Cloud does not
 * read that file from the jars added to its classpath, it loads their Spring Boot auto-configurations.
 */
@AutoConfiguration
@ConditionalOnClass(name = "org.geoserver.wps.DefaultWebProcessingService")
@Conditional(OnGeoServerWpsCondition.class)
public class WpsExtensionsAutoConfiguration {

  private static final Logger LOGGER = Logging.getLogger(WpsExtensionsAutoConfiguration.class);

  @Bean(name = "layerDataSourceValidator")
  public DistinctValues layerDataSourceValidator(GeoServer geoServer) {
    LOGGER.info("Distinct values WPS process loaded");
    return new DistinctValues(geoServer);
  }

}
