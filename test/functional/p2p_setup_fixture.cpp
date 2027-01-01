/**
 * Copyright (c) 2011-2027 libbitcoin developers
 *
 * This file is part of libbitcoin.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
#include "p2p_setup_fixture.hpp"
#include <chrono>
#include <future>
#include <thread>

using namespace bc::system;
using namespace bc::network::messages::peer;

BC_PUSH_WARNING(NO_THROW_IN_NOEXCEPT)

configuration p2p_setup_fixture::configured(const configurator& configure)
{
    configuration config{ test::node_configuration() };
    auto& network_settings = config.network;
    auto& node_settings = config.node;

    config.database.path = TEST_DIRECTORY;
    network_settings.path = TEST_DIRECTORY;
    network_settings.inbound.connections = 1;
    network_settings.inbound.binds.clear();
    network_settings.inbound.binds.emplace_back(P2P_FUNCTIONAL_ENDPOINT);
    network_settings.outbound.connections = 0;
    network_settings.outbound.seeds.clear();
    node_settings.delay_inbound = false;

    // Timed channel drops are not under test (a test of one enables it).
    network_settings.handshake_timeout_seconds = 0;
    network_settings.channel_heartbeat_minutes = 0;
    network_settings.inbound.inactivity_minutes = 0;
    network_settings.inbound.expiration_minutes = 0;
    node_settings.sample_period_seconds = 0;

    // Apply test-specific configuration overrides.
    if (configure)
        configure(config);

    config.database.initialize(config.bitcoin, node_settings.limited_blocks,
        node_settings.provide_filters, node_settings.require_witness,
        node_settings.silent_start_height);
    BC_REQUIRE(!network_settings.initialize());

    return config;
}

p2p_setup_fixture::p2p_setup_fixture(const initializer& setup,
    const configurator& configure)
  : config_{ configured(configure) },
    store_{ config_.database },
    query_{ store_ },
    node_{ query_, config_, log_ }
{
    test::clear(test::directory);

    // Create and populate the store.
    auto ec = store_.create([](auto, auto) {});
    BC_REQUIRE_MESSAGE(!ec, ec.message());

    const chain::block& genesis = config_.bitcoin.genesis_block;
    BC_REQUIRE(query_.initialize(genesis));

    if (setup)
        BC_REQUIRE(setup(query_));

    std::promise<code> started{};
    node_.start([&](const code& ec) NOEXCEPT
    {
        started.set_value(ec);
    });

    // Block until the node is started.
    ec = started.get_future().get();
    BC_REQUIRE_MESSAGE(!ec, ec.message());

    std::promise<code> running{};
    node_.run([&](const code& ec) NOEXCEPT
    {
        running.set_value(ec);
    });

    // Block until the node is running.
    ec = running.get_future().get();
    BC_REQUIRE_MESSAGE(!ec, ec.message());
    connect();
}

p2p_setup_fixture::~p2p_setup_fixture()
{
    for (auto& peer: sockets_)
        peer.close();

    node_.close();
    const auto ec = store_.close([](auto, auto) {});
    BC_WARN_MESSAGE(!ec, ec.message());
    test::clear(test::directory);
}

void p2p_setup_fixture::send(const std::string& command,
    const data_chunk& payload)
{
    const auto head = heading::factory(config_.network.identifier, command,
        payload);
    data_chunk frame(heading::size() + payload.size());
    const auto begin = frame.data();
    const auto end = std::next(begin, heading::size());
    BC_REQUIRE(head.serialize({ begin, end }));

    std::copy(payload.begin(), payload.end(),
        std::next(frame.begin(), heading::size()));
    test::write(socket(), network::io::buffer(frame));
}

std::pair<std::string, data_chunk> p2p_setup_fixture::receive()
{
    data_array<heading::size()> head_data{};
    test::read(socket(), network::io::buffer(head_data));
    const auto head = heading::deserialize(head_data);
    BC_REQUIRE(head);

    data_chunk payload(head->payload_size);
    if (!payload.empty())
        test::read(socket(), network::io::buffer(payload));

    return { head->command, std::move(payload) };
}

object_key p2p_setup_fixture::subscribe()
{
    const auto state = subscription_;
    std::promise<object_key> subscribed{};
    node_.subscribe_chase([state](const code&, event_value value) NOEXCEPT
    {
        {
            std::lock_guard lock(state->mutex);
            state->values.push_back(value);
        }

        state->signal.notify_all();
        return true;
    }, [&](const code&, const object_key& key) NOEXCEPT
    {
        subscribed.set_value(key);
    });

    return subscribed.get_future().get();
}

// State shared, as subscription may outlive call. Either end of subscription
// (event or stop code) completes wait.
uint64_t p2p_setup_fixture::fired_value(uint8_t event,
    const std::function<void()>& act)
{
    const auto value = std::make_shared<std::promise<uint64_t>>();
    auto done = value->get_future();
    const auto interest = system::emplace_shared<network::logger::interest>(
        log_, system::bit_right<uint64_t>(event),
        network::logger::topic::events);

    // The handler holds the interest, released with the subscription.
    log_.subscribe_events(interest, [=, held = interest](const code& ec,
        uint8_t event_, const auto& value_, const auto&) NOEXCEPT
    {
        if (!ec && event_ != event)
            return true;

        value->set_value(ec ? max_uint64 :
            network::logger::to_integer(value_));
        return false;
    });

    act();
    return done.get();
}

data_chunk p2p_setup_fixture::receive(const std::string& command)
{
    while (true)
    {
        auto message = receive();
        if (message.first == command)
            return std::move(message.second);
    }
}

bool p2p_setup_fixture::received(const std::string& command,
    const std::string& terminal)
{
    while (true)
    {
        const auto message = receive();
        if (message.first == command)
            return true;

        if (message.first == terminal)
            return false;
    }
}

bool p2p_setup_fixture::dropped(const std::string& command)
{
    while (true)
    {
        code ec{};
        data_array<heading::size()> head_data{};
        network::io::read(socket(), network::io::buffer(head_data), ec);
        if (ec)
            return true;

        const auto head = heading::deserialize(head_data);
        BC_REQUIRE(head);
        data_chunk payload(head->payload_size);
        network::io::read(socket(), network::io::buffer(payload), ec);
        if (ec)
            return true;

        if (head->command == command)
            return false;
    }
}

size_t p2p_setup_fixture::connect()
{
    auto& peer = sockets_.emplace_back(io_);
    REQUIRE_SUCCESS(peer, connect, node_.binding());
    active_ = sub1(sockets_.size());
    return active_;
}

size_t p2p_setup_fixture::accept()
{
    network::io::acceptor acceptor{ io_, test::loopback() };
    auto& peer = sockets_.emplace_back(io_);
    node_.connect(network::config::endpoint{ acceptor.local_endpoint() });
    REQUIRE_SUCCESS(acceptor, accept, peer);
    active_ = sub1(sockets_.size());
    return active_;
}

void p2p_setup_fixture::select(size_t peer)
{
    active_ = peer;
}

void p2p_setup_fixture::disconnect()
{
    socket().close();
}

network::io::socket& p2p_setup_fixture::socket()
{
    return sockets_.at(active_);
}

bool p2p_setup_fixture::handshake(uint64_t services, uint32_t value,
    bool relay, bool witness_tx)
{
    version out{};
    out.value = value;
    out.services = services;
    out.timestamp = sign_cast<uint64_t>(network::zulu_time());
    out.nonce = 42424242;
    out.user_agent = "/test/";
    out.start_height = 0;
    out.relay = relay;
    send(out, value);

    // Signaled after version and before verack (bip339).
    if (witness_tx)
        send(witness_tx_id_relay{}, value);

    // The node sends its version upon attach and verack upon our version.
    auto got_version = false;
    auto got_acknowledge = false;
    while (!got_version || !got_acknowledge)
    {
        const auto message = receive();
        if (message.first == version::command)
        {
            node_version = version::deserialize(value, message.second);
            if (!node_version)
                return false;

            got_version = true;
        }
        else if (message.first == version_acknowledge::command)
        {
            got_acknowledge = true;
        }
    }

    send(version_acknowledge{}, value);
    return true;
}

system::chain::header p2p_unassociated_setup_fixture::unassociated() NOEXCEPT
{
    const system::settings bitcoin{ chain::selection::mainnet };
    return
    {
        1u,
        bitcoin.genesis_block.hash(),
        system::null_hash,
        0u,
        0u,
        0u
    };
}

bool p2p_limited_setup_fixture::pruned(node::query& query) NOEXCEPT
{
    const auto& block1 = p2p_compact_setup_fixture::block1();
    const auto& coinbase = *block1.transactions_ptr()->front();
    const chain::transaction spend
    {
        1u,
        chain::inputs
        {
            { chain::point{ coinbase.hash(false), 0u }, {}, max_uint32 }
        },
        chain::outputs{ { 42u, chain::script{} } },
        0u
    };

    const chain::block block{ block1.header(), { coinbase, spend } };
    return query.set(block.header(), database::context{ 0, 1, 0 }, {}, false)
        && query.set(block, false, false, true);
}

const system::chain::block& p2p_compact_setup_fixture::block1() NOEXCEPT
{
    const auto data = base16_chunk
    (
        "700000002390633b70f062cb3a3d6814b67e29a80d9d7581db0bcc494d597c92"
        "c50a000062b653e3b510d951a3b7b7b3424fe8620ac5939eba65307ffd28352b"
        "84b572cff7922d53ffff0f1e0000649c01010000000100000000000000000000"
        "00000000000000000000000000000000000000000000ffffffff0a510101062f"
        "503253482fffffffff0100002cd6e2150000232103e26025c37d6d0d968c9dab"
        "cc53b029926c3a1f9709df97c11a8be57d3fa0599cac00000000"
    );
    static const chain::block instance{ data, true };

    return instance;
}

const system::chain::block& p2p_compact_setup_fixture::block2() NOEXCEPT
{
    const auto data = base16_chunk
    (
        "70000000e9b29ca81dbc33de0abf9fdd8f2ff1cb761d6e341f1bdafda31920d5"
        "73090000c56993ee66176e5a88724aff108fe8ce970203db52d2bf59264f315a"
        "e0e53e81f8922d53ffff0f1eaab042f501010000000100000000000000000000"
        "00000000000000000000000000000000000000000000ffffffff0a520102062f"
        "503253482fffffffff010000c2eb0b0000002321038571cdde1e9813d38744fb"
        "023011324d44523dfda04e0080acf9c5ecfe8f942dac00000000"
    );
    static const chain::block instance{ data, true };

    return instance;
}

bool p2p_compact_setup_fixture::await(const condition& satisfied)
{
    using namespace std::chrono;
    const auto deadline = steady_clock::now() + seconds(60);
    while (steady_clock::now() < deadline)
    {
        if (satisfied())
            return true;

        std::this_thread::sleep_for(milliseconds(10));
    }

    return false;
}

bool p2p_compact_setup_fixture::associated(const hash_digest& hash)
{
    return await([&]()
    {
        return query_.is_associated(query_.to_header(hash));
    });
}

bool p2p_compact_candidate_setup_fixture::candidate(node::query& query) NOEXCEPT
{
    const system::settings bitcoin{ chain::selection::mainnet };
    const auto& genesis = bitcoin.genesis_block.header();
    const auto& header1 = block1().header();
    const auto& header2 = block2().header();
    const auto work1 = genesis.proof() + header1.proof();
    const auto work2 = work1 + header2.proof();
    const database::context context1{ 0, 1, genesis.timestamp() };
    const database::context context2{ 0, 2, header1.timestamp() };
    return query.set(header1, context1, work1, false) &&
        query.push_candidate(query.to_header(header1.hash())) &&
        query.set(header2, context2, work2, false) &&
        query.push_candidate(query.to_header(header2.hash()));
}

BC_POP_WARNING()
