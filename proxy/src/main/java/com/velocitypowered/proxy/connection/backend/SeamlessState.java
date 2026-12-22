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

import com.velocitypowered.api.network.ProtocolVersion;
import com.velocitypowered.api.util.GameProfile;
import com.velocitypowered.proxy.connection.MinecraftConnection;
import com.velocitypowered.proxy.connection.client.ConnectedPlayer;
import com.velocitypowered.proxy.protocol.ProtocolUtils;
import com.velocitypowered.proxy.protocol.packet.BossBarPacket;
import com.velocitypowered.proxy.protocol.packet.JoinGamePacket;
import com.velocitypowered.proxy.protocol.packet.config.KnownPacksPacket;
import com.velocitypowered.proxy.protocol.packet.config.RegistrySyncPacket;
import com.velocitypowered.proxy.protocol.packet.config.TagsUpdatePacket;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * What one client currently has on screen, so that a change between two Reef shards can happen
 * without telling the client. Everything runs on the player's event loop. Only for the client
 * versions whose packet ids are listed below.
 */
public final class SeamlessState {

  private static final Set<String> GROUP =
      Set.of(System.getProperty("reef.seamless", "").split(","));
  /** Far above what a server counts up to, so it never meets an entity of a shard. */
  private static final AtomicInteger NEXT_ID = new AtomicInteger(0x60000000);
  private static final String PROPERTY = "reef:seamless";

  /** The numbers of the packets that are read or written here, which differ per version. */
  private record Ids(int addEntity, int removeEntities, int respawn, int chunkRadius,
                     int setObjective, int setTeam, int simulationDistance, int waypoint,
                     int playerCommand, int playerInput) {
  }

  private static final Map<ProtocolVersion, Ids> IDS = Map.of(
      ProtocolVersion.MINECRAFT_1_21_11,
      new Ids(0x01, 0x4B, 0x50, 0x5D, 0x68, 0x6B, 0x6D, 0x88, 0x29, 0x2A),
      ProtocolVersion.MINECRAFT_26_2,
      new Ids(0x01, 0x4D, 0x52, 0x5F, 0x6A, 0x6D, 0x6F, 0x8A, 0x2A, 0x2B));
  private static final int START_SPRINTING = 1;
  private static final int STOP_SPRINTING = 2;

  final int entityId = NEXT_ID.incrementAndGet();
  /** What the client goes by. Not {@link #entityId} if its shard had seamless off when it joined. */
  private int clientEntityId;
  /** Null for a client version that this can't be done for. */
  private final Ids ids;
  public KnownPacksPacket knownPacks;
  /** Sum of the hashes of everything the first shard sent about registries and tags. */
  long registries;
  private String requested;
  private boolean refused;
  private String dimension;
  private int viewDistance;
  private int simulationDistance;
  private CompletableFuture<Void> freeze;

  private final Set<Integer> entities = new HashSet<>();
  private final Set<String> objectives = new HashSet<>();
  private final Set<String> teams = new HashSet<>();
  private final Set<UUID> bossBars = new HashSet<>();
  private final Map<String, byte[]> waypoints = new HashMap<>();
  private byte[] input;
  private byte[] sprint;

  public SeamlessState(ProtocolVersion version) {
    this.ids = GROUP.contains("") ? null : IDS.get(version);
  }

  private static boolean inGroup(VelocityServerConnection conn) {
    return conn != null && GROUP.contains(conn.getServerInfo().getName());
  }

  /** The shard says that this move can be seamless (on foot, sharding border). */
  public void requested(String server) {
    requested = server;
    refused = false;
  }

  /** Go the ordinary way for this move. */
  void refuse() {
    refused = true;
  }

  boolean isSeamless(ConnectedPlayer player, VelocityServerConnection target) {
    return !refused && target.getServerInfo().getName().equals(requested) && inGroup(target)
        && inGroup(player.getConnectedServer()) && knownPacks != null && dimension != null
        && ids != null && clientEntityId == entityId;
  }

  GameProfile addTo(GameProfile profile, ConnectedPlayer player, VelocityServerConnection target) {
    if (!inGroup(target)) {
      return profile;
    }
    List<GameProfile.Property> properties = new ArrayList<>(profile.getProperties());
    properties.removeIf(property -> property.getName().equals(PROPERTY));
    properties.add(new GameProfile.Property(PROPERTY,
        entityId + (isSeamless(player, target) ? ";arrive" : ""), ""));
    return new GameProfile(profile.getId(), profile.getName(), properties);
  }

  CompletableFuture<Void> freeze() {
    freeze = new CompletableFuture<>();
    return freeze;
  }

  /** The old shard saved the player for the last time. */
  public void frozen() {
    if (freeze != null) {
      freeze.complete(null);
    }
  }

  /** The client got a new, empty world. */
  public void joined(JoinGamePacket packet) {
    entities.clear();
    objectives.clear();
    teams.clear();
    bossBars.clear();
    waypoints.clear();
    clientEntityId = packet.getEntityId();
    dimension = dimension(packet);
    viewDistance = packet.getViewDistance();
    simulationDistance = packet.getSimulationDistance();
    input = null;
    sprint = null;
    requested = null;
  }

  private static String dimension(JoinGamePacket packet) {
    return packet.getDimensionInfo() == null ? null : packet.getDimensionInfo().getLevelName();
  }

  boolean fits(JoinGamePacket packet) {
    return packet.getEntityId() == entityId && Objects.equals(dimension(packet), dimension);
  }

  String describe(JoinGamePacket packet) {
    return "id " + packet.getEntityId() + "/" + entityId + ", world " + dimension(packet) + "/"
        + dimension;
  }

  // ---- what the client has

  void toClient(ByteBuf packet) {
    if (ids == null) {
      return;
    }
    final ByteBuf buf = packet.slice();
    final int id = ProtocolUtils.readVarInt(buf);
    if (id == ids.addEntity) {
      entities.add(ProtocolUtils.readVarInt(buf));
    } else if (id == ids.removeEntities) {
      for (int i = ProtocolUtils.readVarInt(buf); i > 0; i--) {
        entities.remove(ProtocolUtils.readVarInt(buf));
      }
    } else if (id == ids.respawn) {
      ProtocolUtils.readVarInt(buf); // dimension type
      final String to = ProtocolUtils.readString(buf);
      if (!to.equals(dimension)) {
        dimension = to;
        entities.clear();
      }
    } else if (id == ids.chunkRadius) {
      viewDistance = ProtocolUtils.readVarInt(buf);
    } else if (id == ids.simulationDistance) {
      simulationDistance = ProtocolUtils.readVarInt(buf);
    } else if (id == ids.setObjective) {
      addOrRemove(objectives, buf);
    } else if (id == ids.setTeam) {
      addOrRemove(teams, buf);
    } else if (id == ids.waypoint) {
      final int operation = ProtocolUtils.readVarInt(buf);
      final byte[] rest = ByteBufUtil.getBytes(buf);
      final String waypoint = buf.readBoolean() ? ProtocolUtils.readUuid(buf).toString()
          : ProtocolUtils.readString(buf);
      if (operation == 1) {
        waypoints.remove(waypoint);
      } else {
        waypoints.put(waypoint, rest);
      }
    }
  }

  private static void addOrRemove(Set<String> set, ByteBuf buf) {
    final String name = ProtocolUtils.readString(buf);
    switch (buf.readByte()) {
      case 0 -> set.add(name);
      case 1 -> set.remove(name);
      default -> { }
    }
  }

  void bossBar(BossBarPacket packet) {
    if (packet.getAction() == BossBarPacket.ADD) {
      bossBars.add(packet.getUuid());
    } else if (packet.getAction() == BossBarPacket.REMOVE) {
      bossBars.remove(packet.getUuid());
    }
  }

  /** The client only says when a key or sprinting changes, so the new shard has to hear the last state. */
  public void fromClient(ByteBuf packet) {
    if (ids == null) {
      return;
    }
    final ByteBuf buf = packet.slice();
    final int id = ProtocolUtils.readVarInt(buf);
    if (id == ids.playerInput) {
      input = ByteBufUtil.getBytes(packet);
    } else if (id == ids.playerCommand) {
      ProtocolUtils.readVarInt(buf); // entity
      final int action = ProtocolUtils.readVarInt(buf);
      if (action == START_SPRINTING) {
        sprint = ByteBufUtil.getBytes(packet);
      } else if (action == STOP_SPRINTING) {
        sprint = null;
      }
    }
  }

  // ---- the swap

  private static ByteBuf packet(int id) {
    final ByteBuf buf = Unpooled.buffer();
    ProtocolUtils.writeVarInt(buf, id);
    return buf;
  }

  /** Takes everything the old shard put on the client away again, except the world itself. */
  int clearClient(MinecraftConnection client) {
    final int removed = entities.size();
    if (!entities.isEmpty()) {
      final ByteBuf buf = packet(ids.removeEntities);
      ProtocolUtils.writeVarInt(buf, entities.size());
      entities.forEach(id -> ProtocolUtils.writeVarInt(buf, id));
      client.delayedWrite(buf);
    }
    for (String name : objectives) {
      client.delayedWrite(remove(ids.setObjective, name));
    }
    for (String name : teams) {
      client.delayedWrite(remove(ids.setTeam, name));
    }
    for (UUID id : bossBars) {
      final BossBarPacket bar = new BossBarPacket();
      bar.setUuid(id);
      bar.setAction(BossBarPacket.REMOVE);
      client.delayedWrite(bar);
    }
    for (byte[] waypoint : waypoints.values()) {
      final ByteBuf buf = packet(ids.waypoint);
      ProtocolUtils.writeVarInt(buf, 1);
      client.delayedWrite(buf.writeBytes(waypoint));
    }
    return removed;
  }

  private static ByteBuf remove(int id, String name) {
    final ByteBuf buf = packet(id);
    ProtocolUtils.writeString(buf, name);
    return buf.writeByte(1);
  }

  void swapped(JoinGamePacket join, MinecraftConnection client, MinecraftConnection server) {
    final byte[] lastInput = input;
    final byte[] lastSprint = sprint;
    final int oldView = viewDistance;
    final int oldSimulation = simulationDistance;
    joined(join);
    if (viewDistance != oldView) {
      final ByteBuf buf = packet(ids.chunkRadius);
      ProtocolUtils.writeVarInt(buf, viewDistance);
      client.delayedWrite(buf);
    }
    if (simulationDistance != oldSimulation) {
      final ByteBuf buf = packet(ids.simulationDistance);
      ProtocolUtils.writeVarInt(buf, simulationDistance);
      client.delayedWrite(buf);
    }
    input = lastInput;
    sprint = lastSprint;
    if (input != null) {
      server.delayedWrite(Unpooled.wrappedBuffer(input));
    }
    if (sprint != null) {
      server.delayedWrite(Unpooled.wrappedBuffer(sprint));
    }
  }

  // ---- registries

  static long hash(RegistrySyncPacket packet) {
    return Arrays.hashCode(ByteBufUtil.getBytes(packet.content())) * 0x9E3779B97F4A7C15L;
  }

  static long hash(TagsUpdatePacket packet) {
    long sum = 0;
    for (var registry : packet.getTags().entrySet()) {
      for (var tag : registry.getValue().entrySet()) {
        sum += Objects.hash(registry.getKey(), tag.getKey(), Arrays.hashCode(tag.getValue()))
            * 0x9E3779B97F4A7C15L;
      }
    }
    return sum;
  }
}
