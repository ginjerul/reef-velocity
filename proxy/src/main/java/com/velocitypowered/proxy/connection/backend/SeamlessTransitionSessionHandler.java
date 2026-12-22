/*
 * Copyright (C) 2019-2023 Velocity Contributors
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package com.velocitypowered.proxy.connection.backend;

import static com.velocitypowered.proxy.protocol.util.PluginMessageUtil.constructChannelsPacket;

import com.velocitypowered.api.event.player.ServerConnectedEvent;
import com.velocitypowered.api.event.player.ServerPostConnectEvent;
import com.velocitypowered.api.proxy.player.TabListEntry;
import com.velocitypowered.api.proxy.server.RegisteredServer;
import com.velocitypowered.proxy.VelocityServer;
import com.velocitypowered.proxy.connection.MinecraftConnection;
import com.velocitypowered.proxy.connection.MinecraftSessionHandler;
import com.velocitypowered.proxy.connection.client.ConnectedPlayer;
import com.velocitypowered.proxy.connection.util.ConnectionMessages;
import com.velocitypowered.proxy.connection.util.ConnectionRequestResults;
import com.velocitypowered.proxy.connection.util.ConnectionRequestResults.Impl;
import com.velocitypowered.proxy.protocol.StateRegistry;
import com.velocitypowered.proxy.protocol.packet.BundleDelimiterPacket;
import com.velocitypowered.proxy.protocol.packet.DisconnectPacket;
import com.velocitypowered.proxy.protocol.packet.JoinGamePacket;
import com.velocitypowered.proxy.protocol.packet.KeepAlivePacket;
import com.velocitypowered.proxy.protocol.packet.RespawnPacket;
import com.velocitypowered.proxy.protocol.packet.ServerboundPlayerLoadedPacket;
import java.util.concurrent.CompletableFuture;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Waits for the new shard to place the player, then swaps the two connections in one go.
 */
final class SeamlessTransitionSessionHandler implements MinecraftSessionHandler {

  private static final Logger logger = LogManager.getLogger(SeamlessTransitionSessionHandler.class);

  private final VelocityServer server;
  private final VelocityServerConnection serverConn;
  private final CompletableFuture<Impl> resultFuture;
  private final ConnectedPlayer player;
  private final long start;
  private final long finished = System.nanoTime();

  SeamlessTransitionSessionHandler(VelocityServer server, VelocityServerConnection serverConn,
      CompletableFuture<Impl> resultFuture, long start) {
    this.server = server;
    this.serverConn = serverConn;
    this.resultFuture = resultFuture;
    this.player = serverConn.getPlayer();
    this.start = start;
  }

  @Override
  public boolean beforeHandle() {
    if (!serverConn.isActive()) {
      serverConn.disconnect();
      return true;
    }
    return false;
  }

  @Override
  public boolean handle(KeepAlivePacket packet) {
    serverConn.ensureConnected().write(packet);
    return true;
  }

  @Override
  public boolean handle(JoinGamePacket packet) {
    final MinecraftConnection smc = serverConn.ensureConnected();
    final RegisteredServer previous = serverConn.getPreviousServer().orElse(null);
    packet.setOnlineMode(player.isOnlineMode());
    smc.setAutoReading(false);
    server.getEventManager()
        .fire(new ServerConnectedEvent(player, serverConn.getServer(), previous))
        .thenRunAsync(() -> {
          if (!serverConn.isActive()) {
            serverConn.disconnect();
            return;
          }
          swap(packet, smc);
          server.getEventManager().fireAndForget(new ServerPostConnectEvent(player, previous));
          resultFuture.complete(ConnectionRequestResults.successful(serverConn.getServer()));
        }, smc.eventLoop()).exceptionally(error -> {
          logger.error("Unable to swap {} to {}", player.getUsername(),
              serverConn.getServerInfo().getName(), error);
          player.disconnect(ConnectionMessages.INTERNAL_SERVER_CONNECTION_ERROR);
          resultFuture.completeExceptionally(error);
          return null;
        });
    return true;
  }

  @Override
  public boolean handle(DisconnectPacket packet) {
    player.getConnection().setAutoReading(true);
    serverConn.disconnect();
    resultFuture.complete(ConnectionRequestResults.forDisconnect(packet, serverConn.getServer()));
    return true;
  }

  private void swap(JoinGamePacket join, MinecraftConnection smc) {
    final MinecraftConnection client = player.getConnection();
    final VelocityServerConnection old = player.getConnectedServer();
    player.setConnectedServer(null);
    if (old != null) {
      old.disconnect();
    }

    if (player.getBundleHandler().isInBundleSession()) {
      player.getBundleHandler().toggleBundleSession();
      client.delayedWrite(BundleDelimiterPacket.INSTANCE);
    }
    final boolean fits = player.seamless().fits(join);
    final String difference = player.seamless().describe(join);
    final int removed = player.seamless().clearClient(client);
    for (TabListEntry entry : player.getTabList().getEntries()) {
      if (!entry.getProfile().getId().equals(player.getUniqueId())) {
        player.getTabList().removeEntry(entry.getProfile().getId());
      }
    }
    player.clearPlayerListHeaderAndFooter();
    player.seamless().swapped(join, client, smc);
    if (!fits) {
      // Not the world the client is in after all. This shows a loading screen, but it is safe.
      logger.warn("{} has to reload the world: {}", player.getUsername(), difference);
      client.delayedWrite(join);
      client.delayedWrite(RespawnPacket.fromJoinGame(join));
    }

    serverConn.setEntityId(join.getEntityId());
    final var channels = server.getChannelRegistrar()
        .getChannelsForProtocol(smc.getProtocolVersion());
    if (!channels.isEmpty()) {
      smc.delayedWrite(constructChannelsPacket(smc.getProtocolVersion(), channels));
    }
    if (!player.getClientsideChannels().isEmpty()) {
      smc.delayedWrite(
          constructChannelsPacket(smc.getProtocolVersion(), player.getClientsideChannels()));
    }
    smc.setActiveSessionHandler(StateRegistry.PLAY,
        new BackendPlaySessionHandler(server, serverConn));
    player.setConnectedServer(serverConn);
    serverConn.completeJoin();
    if (fits) {
      smc.delayedWrite(ServerboundPlayerLoadedPacket.INSTANCE);
      serverConn.setClientLoaded(true);
    }
    client.flush();
    smc.flush();
    smc.setAutoReading(true);
    client.setAutoReading(true);
    logger.info("{} moved to {} seamlessly: {} ms in the background, input held for {} ms, {} entities"
        + " swapped", player.getUsername(), serverConn.getServerInfo().getName(),
        (finished - start) / 1_000_000, (System.nanoTime() - finished) / 1_000_000, removed);
  }

  @Override
  public void disconnected() {
    player.getConnection().setAutoReading(true);
    resultFuture.complete(ConnectionRequestResults.forDisconnect(
        ConnectionMessages.INTERNAL_SERVER_CONNECTION_ERROR, serverConn.getServer()));
  }
}
