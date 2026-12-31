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

import de.terrestris.geoserver.wps.DistinctValues;
import org.geoserver.config.GeoServer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class WpsExtensionsAutoConfigurationTest {

  private final ApplicationContextRunner runner = new ApplicationContextRunner()
    .withConfiguration(AutoConfigurations.of(WpsExtensionsAutoConfiguration.class))
    .withBean(GeoServer.class, () -> mock(GeoServer.class));

  @Test
  void enabledByWpsServiceFlag() {
    runner.withPropertyValues("geoserver.service.wps.enabled=true")
      .run(context -> assertThat(context).hasSingleBean(DistinctValues.class));
  }

  @Test
  void enabledByWebUiServiceFlag() {
    runner.withPropertyValues("geoserver.service.webui.enabled=true")
      .run(context -> assertThat(context).hasSingleBean(DistinctValues.class));
  }

  // GeoServer Cloud 3.0.3 sets geoserver.services and no service flag
  @Test
  void enabledByServicesList() {
    runner.withPropertyValues("geoserver.services=wps")
      .run(context -> assertThat(context).hasSingleBean(DistinctValues.class));
    runner.withPropertyValues("geoserver.services=wms, WebUI")
      .run(context -> assertThat(context).hasSingleBean(DistinctValues.class));
  }

  @Test
  void enabledForAllServices() {
    runner.withPropertyValues("geoserver.services=all")
      .run(context -> assertThat(context).hasSingleBean(DistinctValues.class));
  }

  @Test
  void serviceFlagWinsOverList() {
    runner.withPropertyValues("geoserver.service.wps.enabled=false", "geoserver.services=wps")
      .run(context -> assertThat(context).doesNotHaveBean(DistinctValues.class));
  }

  @Test
  void disabledInOtherServices() {
    runner.withPropertyValues("geoserver.service.wms.enabled=true")
      .run(context -> assertThat(context).doesNotHaveBean(DistinctValues.class));
    runner.withPropertyValues("geoserver.services=wms,wfs")
      .run(context -> assertThat(context).doesNotHaveBean(DistinctValues.class));
  }

  @Test
  void disabledWithoutServiceProperties() {
    runner.run(context -> assertThat(context).doesNotHaveBean(DistinctValues.class));
  }

}
