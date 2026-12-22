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

import com.velocitypowered.api.event.player.PlayerResourcePackStatusEvent;
import com.velocitypowered.proxy.VelocityServer;
import com.velocitypowered.proxy.connection.MinecraftConnection;
import com.velocitypowered.proxy.connection.MinecraftSessionHandler;
import com.velocitypowered.proxy.connection.client.ConnectedPlayer;
import com.velocitypowered.proxy.connection.util.ConnectionMessages;
import com.velocitypowered.proxy.connection.util.ConnectionRequestResults;
import com.velocitypowered.proxy.connection.util.ConnectionRequestResults.Impl;
import com.velocitypowered.proxy.protocol.MinecraftPacket;
import com.velocitypowered.proxy.protocol.ProtocolUtils;
import com.velocitypowered.proxy.protocol.StateRegistry;
import com.velocitypowered.proxy.protocol.netty.MinecraftDecoder;
import com.velocitypowered.proxy.protocol.netty.MinecraftVarintFrameDecoder;
import com.velocitypowered.proxy.protocol.packet.ClientboundCookieRequestPacket;
import com.velocitypowered.proxy.protocol.packet.DisconnectPacket;
import com.velocitypowered.proxy.protocol.packet.KeepAlivePacket;
import com.velocitypowered.proxy.protocol.packet.PluginMessagePacket;
import com.velocitypowered.proxy.protocol.packet.ResourcePackRequestPacket;
import com.velocitypowered.proxy.protocol.packet.ResourcePackResponsePacket;
import com.velocitypowered.proxy.protocol.packet.TransferPacket;
import com.velocitypowered.proxy.protocol.packet.config.CodeOfConductPacket;
import com.velocitypowered.proxy.protocol.packet.config.FinishedUpdatePacket;
import com.velocitypowered.proxy.protocol.packet.config.KnownPacksPacket;
import com.velocitypowered.proxy.protocol.packet.config.RegistrySyncPacket;
import com.velocitypowered.proxy.protocol.packet.config.TagsUpdatePacket;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Logs in on the next shard in the client's place. Nothing from here may reach the client, which is
 * still playing on the old shard.
 */
final class SeamlessConfigSessionHandler implements MinecraftSessionHandler {

  private static final Logger logger = LogManager.getLogger(SeamlessConfigSessionHandler.class);

  private final VelocityServer server;
  private final VelocityServerConnection serverConn;
  private final CompletableFuture<Impl> resultFuture;
  private final ConnectedPlayer player;
  private final long start = System.nanoTime();
  private long registries;
  private boolean fellBack;

  SeamlessConfigSessionHandler(VelocityServer server, VelocityServerConnection serverConn,
      CompletableFuture<Impl> resultFuture) {
    this.server = server;
    this.serverConn = serverConn;
    this.resultFuture = resultFuture;
    this.player = serverConn.getPlayer();
  }

  @Override
  public boolean beforeHandle() {
    if (!serverConn.isActive()) {
      serverConn.disconnect();
      return true;
    }
    return false;
  }

  /** This shard wants something only the client can do or has other data: connect the ordinary way. */
  private boolean fallBack(String why) {
    logger.info("{}: no seamless move to {}: {}", player.getUsername(),
        serverConn.getServerInfo().getName(), why);
    player.getConnection().setAutoReading(true);
    player.seamless().refuse();
    fellBack = true; // closing this connection is not a failure
    serverConn.disconnect();
    serverConn.connect().whenComplete((result, error) -> {
      if (error != null) {
        resultFuture.completeExceptionally(error);
      } else {
        resultFuture.complete(result);
      }
    });
    return true;
  }

  @Override
  public boolean handle(KeepAlivePacket packet) {
    serverConn.ensureConnected().write(packet);
    return true;
  }

  @Override
  public boolean handle(KnownPacksPacket packet) {
    serverConn.ensureConnected().write(player.seamless().knownPacks);
    return true;
  }

  @Override
  public boolean handle(RegistrySyncPacket packet) {
    registries += SeamlessState.hash(packet);
    return true;
  }

  @Override
  public boolean handle(TagsUpdatePacket packet) {
    registries += SeamlessState.hash(packet);
    return true;
  }

  @Override
  public boolean handle(ResourcePackRequestPacket packet) {
    final byte[] hash = packet.toServerPromptedPack().getHash();
    if (hash == null || !player.resourcePackHandler().hasPackAppliedByHash(hash)) {
      return fallBack("resource pack that the client doesn't have");
    }
    for (var status : new PlayerResourcePackStatusEvent.Status[] {
        PlayerResourcePackStatusEvent.Status.ACCEPTED,
        PlayerResourcePackStatusEvent.Status.DOWNLOADED,
        PlayerResourcePackStatusEvent.Status.SUCCESSFUL}) {
      serverConn.ensureConnected().write(
          new ResourcePackResponsePacket(packet.getId(), packet.getHash(), status));
    }
    return true;
  }

  @Override
  public boolean handle(ClientboundCookieRequestPacket packet) {
    return fallBack("cookie request");
  }

  @Override
  public boolean handle(CodeOfConductPacket packet) {
    return fallBack("code of conduct");
  }

  @Override
  public boolean handle(TransferPacket packet) {
    return fallBack("transfer");
  }

  @Override
  public boolean handle(DisconnectPacket packet) {
    serverConn.disconnect();
    resultFuture.complete(ConnectionRequestResults.forDisconnect(packet, serverConn.getServer()));
    return true;
  }

  @Override
  public boolean handle(FinishedUpdatePacket packet) {
    if (registries != player.seamless().registries) {
      return fallBack("its registries (datapacks, plugins) differ from the last shard's");
    }
    final VelocityServerConnection old = player.getConnectedServer();
    if (old == null || old.getConnection() == null) {
      return fallBack("no old shard");
    }
    final MinecraftConnection smc = serverConn.ensureConnected();
    smc.getChannel().pipeline().get(MinecraftVarintFrameDecoder.class)
        .setState(StateRegistry.PLAY);
    smc.getChannel().pipeline().get(MinecraftDecoder.class).setState(StateRegistry.PLAY);

    // What the client does from now on waits in its connection and goes to the new shard.
    player.getConnection().setAutoReading(false);
    final CompletableFuture<Void> frozen = player.seamless().freeze();
    old.getConnection().write(new PluginMessagePacket("reef:shard", Unpooled.EMPTY_BUFFER));
    frozen.orTimeout(2, TimeUnit.SECONDS).whenCompleteAsync((ok, error) -> {
      if (!serverConn.isActive()) {
        player.getConnection().setAutoReading(true);
        resultFuture.complete(ConnectionRequestResults.forDisconnect(
            ConnectionMessages.INTERNAL_SERVER_CONNECTION_ERROR, serverConn.getServer()));
        return;
      }
      if (error != null) {
        fallBack("the old shard didn't answer");
        return;
      }
      if (player.getClientBrand() != null) {
        final ByteBuf brand = Unpooled.buffer();
        ProtocolUtils.writeString(brand, player.getClientBrand());
        smc.write(new PluginMessagePacket("minecraft:brand", brand));
      }
      smc.write(FinishedUpdatePacket.INSTANCE);
      smc.setActiveSessionHandler(StateRegistry.PLAY,
          new SeamlessTransitionSessionHandler(server, serverConn, resultFuture, start));
    }, smc.eventLoop());
    return true;
  }

  @Override
  public void handleGeneric(MinecraftPacket packet) {
    // not for the client
  }

  @Override
  public void disconnected() {
    if (fellBack) {
      return;
    }
    player.getConnection().setAutoReading(true);
    resultFuture.complete(ConnectionRequestResults.forDisconnect(
        ConnectionMessages.INTERNAL_SERVER_CONNECTION_ERROR, serverConn.getServer()));
  }
}
