/*

Copyright (c) 2026, Arvid Norberg
All rights reserved.

You may use, distribute and modify this code under the terms of the BSD license,
see LICENSE file.
*/

#include "test.hpp"

#if TORRENT_USE_I2P

#include "settings.hpp"
#include "setup_transfer.hpp"

#include "libtorrent/i2p_stream.hpp"
#include "libtorrent/io_context.hpp"
#include "libtorrent/socket.hpp"
#include "libtorrent/error_code.hpp"
#include "libtorrent/span.hpp"
#include "libtorrent/session.hpp"
#include "libtorrent/settings_pack.hpp"
#include "libtorrent/alert_types.hpp"
#include "libtorrent/session_stats.hpp"
#include "libtorrent/aux_/escape_string.hpp" // for decode_i2p_destination
#include "libtorrent/hasher.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

using namespace lt;
using namespace std::chrono_literals;

namespace {

struct lookup_result
{
	bool called = false;
	error_code ec;
};

auto record(std::shared_ptr<lookup_result> r)
{
	return [r](error_code const& ec, char const*) {
		r->called = true;
		r->ec = ec;
	};
}

// our own destination must be valid for the session to open
std::string const local_dest = std::string(512, 'A') + "AAAA";

// a hang must fail the test, not time out the whole test run
void run_to_completion(io_context& ios)
{
	ios.restart();
	ios.run_for(10s);
	TEST_CHECK(ios.stopped());
}

void run_until(io_context& ios, bool const& done)
{
	ios.restart();
	auto const deadline = std::chrono::steady_clock::now() + 10s;
	while (!done && ios.run_one_until(deadline))
	{}
	TEST_CHECK(done);
}

}

TORRENT_TEST(name_lookup_without_session)
{
	io_context ios;
	i2p_connection conn(ios);

	auto const r = std::make_shared<lookup_result>();
	conn.async_name_lookup("foo.i2p", record(r));
	TEST_CHECK(!r->called);
	run_to_completion(ios);
	TEST_CHECK(r->called);
	TEST_EQUAL(r->ec, error_code(errors::no_i2p_router));
	TEST_EQUAL(r.use_count(), 1);
}

TORRENT_TEST(close_aborts_queued_name_lookups)
{
	io_context ios;

	// a SAM bridge that never answers keeps the session connecting
	tcp::acceptor sam(ios, tcp::endpoint(make_address_v4("127.0.0.1"), 0), false);
	tcp::socket sam_conn(ios);
	bool accepted = false;
	sam.async_accept(sam_conn, [&](error_code const& ec) { accepted = !ec; });

	i2p_connection conn(ios);
	error_code open_ec;
	conn.open(
		"127.0.0.1", sam.local_endpoint().port(), i2p_session_options{}, [&](error_code const& ec) {
			open_ec = ec;
		});

	auto const r1 = std::make_shared<lookup_result>();
	auto const r2 = std::make_shared<lookup_result>();
	conn.async_name_lookup("foo.i2p", record(r1));
	conn.async_name_lookup("bar.i2p", record(r2));

	run_until(ios, accepted);
	ios.run_for(200ms);
	TEST_CHECK(!conn.is_open());
	TEST_CHECK(!r1->called);
	TEST_CHECK(!r2->called);

	error_code ec;
	conn.close(ec);
	sam_conn.close(ec);
	run_to_completion(ios);

	TEST_CHECK(r1->called);
	TEST_CHECK(r2->called);
	TEST_EQUAL(r1->ec, error_code(boost::asio::error::operation_aborted));
	TEST_EQUAL(r2->ec, error_code(boost::asio::error::operation_aborted));
	TEST_EQUAL(open_ec, error_code(boost::asio::error::operation_aborted));
	TEST_EQUAL(r1.use_count(), 1);
	TEST_EQUAL(r2.use_count(), 1);

	// nothing would drain the queue after close()
	auto const r3 = std::make_shared<lookup_result>();
	conn.async_name_lookup("baz.i2p", record(r3));
	run_to_completion(ios);
	TEST_CHECK(r3->called);
	TEST_EQUAL(r3->ec, error_code(errors::no_i2p_router));
}

TORRENT_TEST(failed_sam_connect_aborts_queued_name_lookups)
{
	io_context ios;

	tcp::acceptor sam(ios, tcp::endpoint(make_address_v4("127.0.0.1"), 0), false);
	tcp::socket sam_conn(ios);
	sam.async_accept(sam_conn, [&](error_code const&) {
		error_code ignore;
		sam_conn.close(ignore);
	});

	i2p_connection conn(ios);
	error_code open_ec;
	conn.open(
		"127.0.0.1", sam.local_endpoint().port(), i2p_session_options{}, [&](error_code const& ec) {
			open_ec = ec;
		});

	auto const r1 = std::make_shared<lookup_result>();
	auto const r2 = std::make_shared<lookup_result>();
	conn.async_name_lookup("foo.i2p", record(r1));
	conn.async_name_lookup("bar.i2p", record(r2));

	run_to_completion(ios);

	TEST_CHECK(open_ec);
	TEST_CHECK(!conn.is_open());
	TEST_CHECK(r1->called);
	TEST_CHECK(r2->called);
	TEST_EQUAL(r1->ec, open_ec);
	TEST_EQUAL(r2->ec, open_ec);
	TEST_EQUAL(r1.use_count(), 1);
	TEST_EQUAL(r2.use_count(), 1);
}

TORRENT_TEST(open_closes_replaced_session)
{
	io_context ios;

	// the first SAM bridge never answers, reading is only to detect the
	// client closing the connection
	tcp::acceptor sam1(ios, tcp::endpoint(make_address_v4("127.0.0.1"), 0), false);
	tcp::socket sam1_conn(ios);
	std::array<char, 1024> buf;
	bool sam1_closed = false;
	std::function<void(error_code const&, std::size_t)> const drain = [&](error_code const& ec,
																		  std::size_t) {
		if (ec)
		{
			sam1_closed = true;
			return;
		}
		sam1_conn.async_read_some(boost::asio::buffer(buf), drain);
	};
	bool accepted = false;
	sam1.async_accept(sam1_conn, [&](error_code const& ec) {
		accepted = !ec;
		if (accepted)
			drain({}, 0);
	});

	i2p_connection conn(ios);
	error_code open1_ec;
	conn.open("127.0.0.1",
		sam1.local_endpoint().port(),
		i2p_session_options{},
		[&](error_code const& ec) { open1_ec = ec; });
	run_until(ios, accepted);

	tcp::acceptor sam2(ios, tcp::endpoint(make_address_v4("127.0.0.1"), 0), false);
	tcp::socket sam2_conn(ios);
	sam2.async_accept(sam2_conn, [&](error_code const&) {
		error_code ignore;
		sam2_conn.close(ignore);
	});

	error_code open2_ec;
	conn.open("127.0.0.1",
		sam2.local_endpoint().port(),
		i2p_session_options{},
		[&](error_code const& ec) { open2_ec = ec; });

	run_to_completion(ios);

	TEST_EQUAL(open1_ec, error_code(boost::asio::error::operation_aborted));
	TEST_CHECK(open2_ec);
	TEST_CHECK(open2_ec != error_code(boost::asio::error::operation_aborted));
	TEST_CHECK(sam1_closed);
}

TORRENT_TEST(sam_error_reply_drops_session)
{
	io_context ios;

	// a SAM bridge that rejects HELLO but leaves its end of the connection
	// open, reading on is only to detect the client closing it
	tcp::acceptor sam(ios, tcp::endpoint(make_address_v4("127.0.0.1"), 0), false);
	tcp::socket sam_conn(ios);
	std::array<char, 1024> buf;
	int accepted = 0;
	int closed = 0;
	std::function<void(error_code const&, std::size_t)> const drain = [&](error_code const& ec,
																		  std::size_t) {
		if (ec)
		{
			++closed;
			error_code ignore;
			sam_conn.close(ignore);
			return;
		}
		sam_conn.async_read_some(boost::asio::buffer(buf), drain);
	};
	std::string const reply = "HELLO REPLY RESULT=I2P_ERROR\n";
	auto const serve = [&] {
		sam.async_accept(sam_conn, [&](error_code const& ec) {
			if (ec)
				return;
			++accepted;
			// the client's HELLO is a single short write
			sam_conn.async_read_some(
				boost::asio::buffer(buf), [&](error_code const& e, std::size_t) {
					if (e)
						return drain(e, 0);
					boost::asio::async_write(sam_conn, boost::asio::buffer(reply), drain);
				});
		});
	};
	serve();

	i2p_connection conn(ios);
	error_code open_ec;
	auto const open = [&] {
		conn.open("127.0.0.1",
			sam.local_endpoint().port(),
			i2p_session_options{},
			[&](error_code const& ec) { open_ec = ec; });
	};
	open();

	auto const r1 = std::make_shared<lookup_result>();
	conn.async_name_lookup("foo.i2p", record(r1));

	run_to_completion(ios);

	error_code const sam_error(i2p_error::i2p_error, i2p_category());
	TEST_EQUAL(open_ec, sam_error);
	TEST_EQUAL(accepted, 1);
	TEST_EQUAL(closed, 1);
	TEST_CHECK(!conn.is_open());
	TEST_CHECK(r1->called);
	TEST_EQUAL(r1->ec, sam_error);
	TEST_EQUAL(r1.use_count(), 1);

	auto const r2 = std::make_shared<lookup_result>();
	conn.async_name_lookup("bar.i2p", record(r2));
	run_to_completion(ios);
	TEST_CHECK(r2->called);
	TEST_EQUAL(r2->ec, error_code(errors::no_i2p_router));

	// the same SAM bridge is retried
	open_ec.clear();
	serve();
	open();
	run_to_completion(ios);
	TEST_EQUAL(accepted, 2);
	TEST_EQUAL(closed, 2);
	TEST_EQUAL(open_ec, sam_error);
}

TORRENT_TEST(closed_sam_socket_fails_name_lookups)
{
	io_context ios;

	// a SAM bridge that sets up the session, then drops the connection on the
	// first name lookup
	tcp::acceptor sam(ios, tcp::endpoint(make_address_v4("127.0.0.1"), 0), false);
	tcp::socket sam_conn(ios);
	std::array<char, 1024> buf;
	std::array<std::string, 3> const replies{{"HELLO REPLY RESULT=OK\n",
		"SESSION STATUS RESULT=OK\n",
		"NAMING REPLY RESULT=OK NAME=ME VALUE=" + local_dest + "\n"}};
	std::size_t next_reply = 0;
	std::string pending;
	std::function<void(error_code const&, std::size_t)> const serve = [&](error_code const& ec,
																		  std::size_t const len) {
		if (ec)
			return;
		pending.clear();
		for (char const c : span<char const>(buf.data(), int(len)))
		{
			if (c != '\n')
				continue;
			if (next_reply == replies.size())
			{
				error_code ignore;
				sam_conn.close(ignore);
				return;
			}
			pending += replies[next_reply++];
		}
		if (pending.empty())
		{
			sam_conn.async_read_some(boost::asio::buffer(buf), serve);
			return;
		}
		boost::asio::async_write(
			sam_conn, boost::asio::buffer(pending), [&](error_code const& e, std::size_t) {
				if (e)
					return serve(e, 0);
				sam_conn.async_read_some(boost::asio::buffer(buf), serve);
			});
	};
	sam.async_accept(sam_conn, [&](error_code const& ec) {
		if (ec)
			return;
		sam_conn.async_read_some(boost::asio::buffer(buf), serve);
	});

	i2p_connection conn(ios);
	error_code open_ec;
	conn.open(
		"127.0.0.1", sam.local_endpoint().port(), i2p_session_options{}, [&](error_code const& ec) {
			open_ec = ec;
		});

	auto const r1 = std::make_shared<lookup_result>();
	auto const r2 = std::make_shared<lookup_result>();
	conn.async_name_lookup("foo.i2p", record(r1));
	conn.async_name_lookup("bar.i2p", record(r2));

	run_to_completion(ios);

	TEST_EQUAL(next_reply, replies.size());
	TEST_CHECK(!open_ec);
	TEST_CHECK(conn.local_endpoint().empty());
	TEST_CHECK(!conn.is_open());
	TEST_CHECK(r1->called);
	TEST_CHECK(r2->called);
	TEST_CHECK(r1->ec);
	TEST_EQUAL(r2->ec, r1->ec);
	TEST_EQUAL(r1.use_count(), 1);
	TEST_EQUAL(r2.use_count(), 1);

	auto const r3 = std::make_shared<lookup_result>();
	conn.async_name_lookup("baz.i2p", record(r3));
	run_to_completion(ios);
	TEST_CHECK(r3->called);
	TEST_EQUAL(r3->ec, error_code(errors::no_i2p_router));
	TEST_EQUAL(r3.use_count(), 1);
}

TORRENT_TEST(invalid_name_lookup_keeps_session)
{
	io_context ios;

	// a SAM bridge that sets up the session and answers one name lookup
	tcp::acceptor sam(ios, tcp::endpoint(make_address_v4("127.0.0.1"), 0), false);
	tcp::socket sam_conn(ios);
	std::array<char, 1024> buf;
	std::array<std::string, 4> const replies{{"HELLO REPLY RESULT=OK\n",
		"SESSION STATUS RESULT=OK\n",
		"NAMING REPLY RESULT=OK NAME=ME VALUE=" + local_dest + "\n",
		"NAMING REPLY RESULT=OK NAME=bar.i2p VALUE=bar-dest\n"}};
	std::size_t next_reply = 0;
	std::string pending;
	std::function<void(error_code const&, std::size_t)> const serve = [&](error_code const& ec,
																		  std::size_t const len) {
		if (ec)
			return;
		pending.clear();
		for (char const c : span<char const>(buf.data(), int(len)))
		{
			if (c == '\n' && next_reply < replies.size())
				pending += replies[next_reply++];
		}
		if (pending.empty())
		{
			sam_conn.async_read_some(boost::asio::buffer(buf), serve);
			return;
		}
		boost::asio::async_write(
			sam_conn, boost::asio::buffer(pending), [&](error_code const& e, std::size_t) {
				if (e)
					return serve(e, 0);
				sam_conn.async_read_some(boost::asio::buffer(buf), serve);
			});
	};
	sam.async_accept(sam_conn, [&](error_code const& ec) {
		if (ec)
			return;
		sam_conn.async_read_some(boost::asio::buffer(buf), serve);
	});

	i2p_connection conn(ios);
	error_code open_ec;
	conn.open(
		"127.0.0.1", sam.local_endpoint().port(), i2p_session_options{}, [&](error_code const& ec) {
			open_ec = ec;
		});

	// rejected without any I/O, the session must survive for later lookups
	std::string const long_name(2000, 'a');
	auto const r1 = std::make_shared<lookup_result>();
	auto const r2 = std::make_shared<lookup_result>();
	auto const r3 = std::make_shared<lookup_result>();
	conn.async_name_lookup(long_name.c_str(), record(r1));
	conn.async_name_lookup("a.i2p\nSTREAM ACCEPT ID=foo", record(r2));
	conn.async_name_lookup("bar.i2p", record(r3));

	run_until(ios, r3->called);

	error_code const invalid_name(i2p_error::invalid_key);
	TEST_EQUAL(next_reply, replies.size());
	TEST_CHECK(!open_ec);
	TEST_CHECK(conn.is_open());
	TEST_CHECK(r1->called);
	TEST_CHECK(r2->called);
	TEST_EQUAL(r1->ec, invalid_name);
	TEST_EQUAL(r2->ec, invalid_name);
	TEST_CHECK(!r3->ec);
	TEST_EQUAL(r1.use_count(), 1);
	TEST_EQUAL(r2.use_count(), 1);
	TEST_EQUAL(r3.use_count(), 1);

	error_code ignore;
	conn.close(ignore);
	sam_conn.close(ignore);
	sam.close(ignore);
	run_to_completion(ios);
}

TORRENT_TEST(unterminated_sam_reply_fails_open)
{
	io_context ios;

	// a SAM bridge whose HELLO reply never ends
	tcp::acceptor sam(ios, tcp::endpoint(make_address_v4("127.0.0.1"), 0), false);
	tcp::socket sam_conn(ios);
	std::array<char, 1024> buf;
	bool closed = false;
	std::function<void(error_code const&, std::size_t)> const drain = [&](error_code const& ec,
																		  std::size_t) {
		if (ec)
		{
			closed = true;
			error_code ignore;
			sam_conn.close(ignore);
			return;
		}
		sam_conn.async_read_some(boost::asio::buffer(buf), drain);
	};
	std::string const reply(100000, 'A');
	sam.async_accept(sam_conn, [&](error_code const& ec) {
		if (ec)
			return;
		// the client's HELLO is a single short write
		sam_conn.async_read_some(boost::asio::buffer(buf), [&](error_code const& e, std::size_t) {
			if (e)
				return drain(e, 0);
			boost::asio::async_write(sam_conn, boost::asio::buffer(reply), drain);
		});
	});

	i2p_connection conn(ios);
	error_code open_ec;
	conn.open(
		"127.0.0.1", sam.local_endpoint().port(), i2p_session_options{}, [&](error_code const& ec) {
			open_ec = ec;
		});

	auto const r1 = std::make_shared<lookup_result>();
	conn.async_name_lookup("foo.i2p", record(r1));

	run_to_completion(ios);

	error_code const parse_error(i2p_error::parse_failed, i2p_category());
	TEST_EQUAL(open_ec, parse_error);
	TEST_CHECK(closed);
	TEST_CHECK(!conn.is_open());
	TEST_CHECK(r1->called);
	TEST_EQUAL(r1->ec, parse_error);
	TEST_EQUAL(r1.use_count(), 1);
}

namespace {

// reads one line from the session, without the newline
std::string read_sam_line(tcp::socket& s)
{
	std::string ret;
	for (;;)
	{
		char c;
		error_code ec;
		boost::asio::read(s, boost::asio::buffer(&c, 1), ec);
		if (ec || c == '\n')
			return ret;
		ret += c;
	}
}

void write_sam_line(tcp::socket& s, std::string const& line)
{
	error_code ec;
	boost::asio::write(s, boost::asio::buffer(line), ec);
	TEST_CHECK(!ec);
}

bool starts_with(std::string const& s, char const* prefix)
{
	return s.compare(0, std::strlen(prefix), prefix) == 0;
}

// waits for the session to connect to the SAM bridge
bool accept_sam(io_context& ios, tcp::acceptor& sam, tcp::socket& s)
{
	bool accepted = false;
	sam.async_accept(s, [&](error_code const& ec) { accepted = !ec; });
	auto const deadline = std::chrono::steady_clock::now() + 10s;
	ios.restart();
	while (!accepted && ios.run_one_until(deadline))
	{}
	if (!accepted)
	{
		error_code ignore;
		sam.cancel(ignore);
		ios.restart();
		ios.poll();
	}
	return accepted;
}

void serve_sam_session(io_context& ios, tcp::acceptor& sam, tcp::socket& s)
{
	TEST_CHECK(accept_sam(ios, sam, s));
	TEST_CHECK(starts_with(read_sam_line(s), "HELLO"));
	write_sam_line(s, "HELLO REPLY RESULT=OK VERSION=3.1\n");
	TEST_CHECK(starts_with(read_sam_line(s), "SESSION CREATE"));
	write_sam_line(s, "SESSION STATUS RESULT=OK\n");
	TEST_CHECK(starts_with(read_sam_line(s), "NAMING LOOKUP NAME=ME"));
	write_sam_line(s, "NAMING REPLY RESULT=OK NAME=ME VALUE=" + local_dest + "\n");
}

// returns whether the session asked to accept incoming connections
bool serve_sam_accept(io_context& ios, tcp::acceptor& sam, tcp::socket& s)
{
	if (!accept_sam(ios, sam, s))
		return false;
	TEST_CHECK(starts_with(read_sam_line(s), "HELLO"));
	write_sam_line(s, "HELLO REPLY RESULT=OK VERSION=3.1\n");
	return starts_with(read_sam_line(s), "STREAM ACCEPT");
}

} // anonymous namespace

// when the SAM bridge goes away (e.g. the i2p router is restarted), the
// pending STREAM ACCEPT fails. Once the session is pointed at the bridge
// again, it must accept incoming connections on the new SAM session
TORRENT_TEST(accept_after_sam_bridge_restart)
{
	io_context ios;
	tcp::acceptor sam(ios, tcp::endpoint(make_address_v4("127.0.0.1"), 0), false);

	settings_pack pack = settings();
	pack.set_str(settings_pack::listen_interfaces, "127.0.0.1:0");
	pack.set_str(settings_pack::i2p_hostname, "127.0.0.1");
	pack.set_int(settings_pack::i2p_port, sam.local_endpoint().port());
	lt::session ses(pack);

	tcp::socket ctrl1(ios);
	tcp::socket accept1(ios);
	serve_sam_session(ios, sam, ctrl1);
	TEST_CHECK(serve_sam_accept(ios, sam, accept1));

	// the router goes away
	error_code ignore;
	accept1.close(ignore);
	ctrl1.close(ignore);
	auto const accept_failed = [](alert const* a) {
		auto const* la = alert_cast<listen_failed_alert>(a);
		return la && la->socket_type == socket_type_t::i2p && la->op == operation_t::sock_accept;
	};
	TEST_CHECK(wait_for_alert(ses, "ses", accept_failed, 10s));

	// the router is back, the application reconnects the session
	settings_pack p;
	p.set_str(settings_pack::i2p_hostname, "");
	ses.apply_settings(p);
	p.set_str(settings_pack::i2p_hostname, "127.0.0.1");
	ses.apply_settings(p);

	tcp::socket ctrl2(ios);
	tcp::socket accept2(ios);
	serve_sam_session(ios, sam, ctrl2);
	TEST_CHECK(serve_sam_accept(ios, sam, accept2));
}

// up to I2P 2.14.1, the Java SAM bridge doesn't close a pending STREAM ACCEPT
// when the MASTER session it belongs to ends. It must not keep us from accepting
// incoming connections on the next session
TORRENT_TEST(accept_left_open_by_sam_bridge)
{
	io_context ios;
	tcp::acceptor sam(ios, tcp::endpoint(make_address_v4("127.0.0.1"), 0), false);

	settings_pack pack = settings();
	pack.set_str(settings_pack::listen_interfaces, "127.0.0.1:0");
	pack.set_str(settings_pack::i2p_hostname, "127.0.0.1");
	pack.set_int(settings_pack::i2p_port, sam.local_endpoint().port());
	lt::session ses(pack);

	tcp::socket ctrl1(ios);
	tcp::socket accept1(ios);
	serve_sam_session(ios, sam, ctrl1);
	TEST_CHECK(serve_sam_accept(ios, sam, accept1));
	write_sam_line(accept1, "STREAM STATUS RESULT=OK\n");

	// only the control connection is closed. The session reconnects on its own
	error_code ignore;
	ctrl1.close(ignore);
	tcp::socket ctrl2(ios);
	tcp::socket accept2(ios);
	serve_sam_session(ios, sam, ctrl2);
	TEST_CHECK(serve_sam_accept(ios, sam, accept2));

	// the old one was given up. Closing a socket with an outstanding read resets
	// the connection on windows
	accept1.non_blocking(true, ignore);
	char c;
	error_code ec;
	accept1.read_some(boost::asio::buffer(&c, 1), ec);
	TEST_CHECK(ec == boost::asio::error::eof || ec == boost::asio::error::connection_reset);

	// one incoming connection is followed by the next
	write_sam_line(accept2, "STREAM STATUS RESULT=OK\n" + local_dest + "\n");
	tcp::socket accept3(ios);
	TEST_CHECK(serve_sam_accept(ios, sam, accept3));
}

// the local endpoint of an incoming i2p connection is our end of the SAM
// bridge connection, which is not one of the outgoing interfaces
TORRENT_TEST(incoming_i2p_with_outgoing_interfaces)
{
	io_context ios;
	tcp::acceptor sam(ios, tcp::endpoint(make_address_v4("127.0.0.1"), 0), false);

	settings_pack pack = settings();
	pack.set_str(settings_pack::listen_interfaces, "127.0.0.2:0");
	pack.set_str(settings_pack::outgoing_interfaces, "127.0.0.2");
	pack.set_str(settings_pack::i2p_hostname, "127.0.0.1");
	pack.set_int(settings_pack::i2p_port, sam.local_endpoint().port());
	lt::session ses(pack);

	tcp::socket ctrl(ios);
	tcp::socket accept(ios);
	serve_sam_session(ios, sam, ctrl);
	TEST_CHECK(serve_sam_accept(ios, sam, accept));

	// incoming connections are rejected unless there's an active torrent
	add_torrent_params atp = ::create_torrent(nullptr, "temporary", 16 * 1024, 13, false);
	atp.save_path = ".";
	atp.flags &= ~(torrent_flags::paused | torrent_flags::auto_managed);
	ses.async_add_torrent(std::move(atp));
	TEST_CHECK(wait_for_alert(ses, torrent_checked_alert::alert_type, "ses"));

	write_sam_line(accept, "STREAM STATUS RESULT=OK\n");
	write_sam_line(accept, std::string(512, 'b') + "AAAA\n");

	bool blocked = false;
	TEST_CHECK(wait_for_alert(
		ses,
		"ses",
		[&](alert const* a) {
			if (auto const* pb = alert_cast<peer_blocked_alert>(a))
			{
				if (pb->reason == peer_blocked_alert::invalid_local_interface)
					blocked = true;
				return blocked;
			}
			auto const* ic = alert_cast<incoming_connection_alert>(a);
			return ic && ic->socket_type == socket_type_t::i2p;
		},
		seconds(10)));
	TEST_CHECK(!blocked);
}

// an incoming i2p connection says nothing about whether our listen port is
// reachable
TORRENT_TEST(incoming_i2p_not_has_incoming_connections)
{
	io_context ios;
	tcp::acceptor sam(ios, tcp::endpoint(make_address_v4("127.0.0.1"), 0), false);

	settings_pack pack = settings();
	pack.set_str(settings_pack::listen_interfaces, "127.0.0.1:0");
	pack.set_str(settings_pack::i2p_hostname, "127.0.0.1");
	pack.set_int(settings_pack::i2p_port, sam.local_endpoint().port());
	lt::session ses(pack);

	tcp::socket ctrl(ios);
	tcp::socket accept(ios);
	serve_sam_session(ios, sam, ctrl);
	TEST_CHECK(serve_sam_accept(ios, sam, accept));

	// incoming connections are rejected unless there's an active torrent
	add_torrent_params atp = ::create_torrent(nullptr, "temporary", 16 * 1024, 13, false);
	atp.save_path = ".";
	atp.flags &= ~(torrent_flags::paused | torrent_flags::auto_managed);
	ses.async_add_torrent(std::move(atp));
	TEST_CHECK(wait_for_alert(ses, torrent_checked_alert::alert_type, "ses"));

	write_sam_line(accept, "STREAM STATUS RESULT=OK\n");
	write_sam_line(accept, std::string(512, 'b') + "AAAA\n");

	TEST_CHECK(wait_for_alert(
		ses,
		"ses",
		[](alert const* a) {
			auto const* ic = alert_cast<incoming_connection_alert>(a);
			return ic && ic->socket_type == socket_type_t::i2p;
		},
		seconds(10)));

	ses.post_session_stats();
	alert const* a = wait_for_alert(ses, session_stats_alert::alert_type, "ses");
	TEST_CHECK(a != nullptr);
	if (a == nullptr)
		return;
	int const idx = find_metric_idx("net.has_incoming_connections");
	TEST_CHECK(idx >= 0);
	if (idx < 0)
		return;
	TEST_EQUAL(alert_cast<session_stats_alert>(a)->counters()[idx], 0);
}

TORRENT_TEST(outgoing_i2p_with_outgoing_interfaces)
{
	io_context ios;
	tcp::acceptor sam(ios, tcp::endpoint(make_address_v4("127.0.0.1"), 0), false);

	settings_pack pack = settings();
	pack.set_str(settings_pack::listen_interfaces, "127.0.0.2:0");
	pack.set_str(settings_pack::outgoing_interfaces, "127.0.0.2");
	pack.set_str(settings_pack::i2p_hostname, "127.0.0.1");
	pack.set_int(settings_pack::i2p_port, sam.local_endpoint().port());
	lt::session ses(pack);

	tcp::socket ctrl(ios);
	tcp::socket accept(ios);
	serve_sam_session(ios, sam, ctrl);
	TEST_CHECK(serve_sam_accept(ios, sam, accept));

	add_torrent_params atp = ::create_torrent(nullptr, "temporary", 16 * 1024, 13, false);
	atp.save_path = ".";
	atp.flags &= ~(torrent_flags::paused | torrent_flags::auto_managed);
	ses.async_add_torrent(std::move(atp));
	alert const* a = wait_for_alert(ses, torrent_checked_alert::alert_type, "ses");
	TEST_CHECK(a != nullptr);
	if (a == nullptr)
		return;
	torrent_handle const h = alert_cast<torrent_checked_alert>(a)->handle;

	std::string const dest = std::string(512, 'b') + "AAAA";
	h.connect_peer(hasher256(decode_i2p_destination(dest)).final());

	TEST_CHECK(starts_with(read_sam_line(ctrl), "NAMING LOOKUP NAME="));
	write_sam_line(ctrl, "NAMING REPLY RESULT=OK NAME=peer VALUE=" + dest + "\n");

	tcp::socket conn(ios);
	TEST_CHECK(accept_sam(ios, sam, conn));
	TEST_CHECK(starts_with(read_sam_line(conn), "HELLO"));
	write_sam_line(conn, "HELLO REPLY RESULT=OK VERSION=3.1\n");
	TEST_CHECK(starts_with(read_sam_line(conn), "STREAM CONNECT"));
	write_sam_line(conn, "STREAM STATUS RESULT=OK\n");

	// outgoing_interfaces must not be applied to the SAM socket. If it were,
	// the connection would be closed here instead of sending the handshake
	std::array<char, 1> buf{};
	error_code ec;
	boost::asio::read(conn, boost::asio::buffer(buf), ec);
	TEST_CHECK(!ec);
	// protocol identifier length of the plaintext BitTorrent handshake
	TEST_EQUAL(int(buf[0]), 19);
}

namespace {

// a SAM bridge that answers each line it receives with the next reply in a
// script, and records the lines
struct scripted_sam
{
	explicit scripted_sam(io_context& ios)
		: m_acceptor(ios, tcp::endpoint(make_address_v4("127.0.0.1"), 0), false)
		, m_socket(ios)
	{}

	int port() const { return m_acceptor.local_endpoint().port(); }

	// serves one connection. An empty reply closes it. If there are replies for
	// a second connection, it's accepted once the first one is closed
	void serve(std::vector<std::string> replies, std::vector<std::string> second = {})
	{
		error_code ignore;
		m_socket.close(ignore);
		m_replies = std::move(replies);
		m_second = std::move(second);
		m_line.clear();
		m_next_reply = 0;
		m_acceptor.async_accept(m_socket, [this](error_code const& ec) {
			if (!ec)
				read();
		});
	}

	// sends something the client didn't ask for
	void send(std::string const& line)
	{
		error_code ec;
		boost::asio::write(m_socket, boost::asio::buffer(line), ec);
		TEST_CHECK(!ec);
	}

	void close_connection()
	{
		error_code ignore;
		m_socket.close(ignore);
	}

	void close()
	{
		error_code ignore;
		m_socket.close(ignore);
		m_acceptor.close(ignore);
	}

	std::vector<std::string> lines;

	// set to false to leave what the client sends in the socket
	bool reading = true;

private:
	void read()
	{
		if (!reading)
			return;
		m_socket.async_read_some(
			boost::asio::buffer(m_buf), [this](error_code const& ec, std::size_t const len) {
				if (ec)
				{
					if (ec != boost::asio::error::operation_aborted)
						serve_second();
					return;
				}
				m_pending.clear();
				for (char const c : span<char const>(m_buf.data(), int(len)))
				{
					if (c != '\n')
					{
						m_line += c;
						continue;
					}
					lines.push_back(std::exchange(m_line, {}));
					// a PONG is not a command
					if (!starts_with(lines.back(), "PONG") && m_next_reply < m_replies.size())
					{
						if (m_replies[m_next_reply].empty())
							return serve_second();
						m_pending += m_replies[m_next_reply++];
					}
				}
				if (m_pending.empty())
					return read();
				boost::asio::async_write(m_socket,
					boost::asio::buffer(m_pending),
					[this](error_code const& e, std::size_t) {
						if (!e)
							read();
					});
			});
	}

	void serve_second()
	{
		close_connection();
		if (!m_second.empty())
			serve(std::move(m_second));
	}

	tcp::acceptor m_acceptor;
	tcp::socket m_socket;
	std::array<char, 1024> m_buf;
	std::vector<std::string> m_replies;
	std::vector<std::string> m_second;
	std::size_t m_next_reply = 0;
	std::string m_line;
	std::string m_pending;
};

bool starts_with(std::string const& s, std::string const& prefix)
{
	return starts_with(s, prefix.c_str());
}

std::string const naming_reply_me = "NAMING REPLY RESULT=OK NAME=ME VALUE=" + local_dest + "\n";

}

// a SAM bridge supporting SAM 3.3 gets a MASTER session with a STREAM
// subsession, which is the one to use for streams
TORRENT_TEST(sam33_creates_master_session)
{
	io_context ios;
	scripted_sam sam(ios);
	sam.serve({"HELLO REPLY RESULT=OK VERSION=3.3\n",
		"SESSION STATUS RESULT=OK DESTINATION=foo\n",
		"SESSION STATUS RESULT=OK DESTINATION=foo\n",
		naming_reply_me});

	i2p_connection conn(ios);
	bool done = false;
	error_code open_ec;
	conn.open("127.0.0.1", sam.port(), i2p_session_options{}, [&](error_code const& ec) {
		open_ec = ec;
		done = true;
	});
	run_until(ios, done);

	TEST_CHECK(!open_ec);
	TEST_CHECK(conn.is_open());
	TEST_CHECK(conn.is_master_session());
	TEST_EQUAL(conn.local_endpoint(), local_dest);

	TEST_EQUAL(sam.lines.size(), 4);
	if (sam.lines.size() == 4)
	{
		TEST_EQUAL(sam.lines[0], "HELLO VERSION MIN=3.1 MAX=3.3");
		TEST_CHECK(starts_with(sam.lines[1], "SESSION CREATE STYLE=MASTER ID="));
		TEST_EQUAL(sam.lines[2], std::string("SESSION ADD STYLE=STREAM ID=") + conn.session_id());
		TEST_EQUAL(sam.lines[3], "NAMING LOOKUP NAME=ME");

		// the MASTER session and its subsession must have different IDs
		std::string const stream_id = conn.session_id();
		TEST_CHECK(!starts_with(sam.lines[1], "SESSION CREATE STYLE=MASTER ID=" + stream_id + " "));
	}

	error_code ignore;
	conn.close(ignore);
	TEST_CHECK(!conn.is_master_session());
	sam.close();
	run_to_completion(ios);
}

// a SAM bridge that doesn't support SAM 3.3 gets a plain STREAM session
TORRENT_TEST(sam31_creates_stream_session)
{
	for (char const* const hello : {"HELLO REPLY RESULT=OK VERSION=3.1\n",
			 "HELLO REPLY RESULT=OK VERSION=3.2\n",
			 "HELLO REPLY RESULT=OK\n",
			 "HELLO REPLY RESULT=OK VERSION=bogus\n"})
	{
		io_context ios;
		scripted_sam sam(ios);
		sam.serve({hello, "SESSION STATUS RESULT=OK DESTINATION=foo\n", naming_reply_me});

		i2p_connection conn(ios);
		bool done = false;
		error_code open_ec;
		conn.open("127.0.0.1", sam.port(), i2p_session_options{}, [&](error_code const& ec) {
			open_ec = ec;
			done = true;
		});
		run_until(ios, done);

		TEST_CHECK(!open_ec);
		TEST_CHECK(conn.is_open());
		TEST_CHECK(!conn.is_master_session());

		TEST_EQUAL(sam.lines.size(), 3);
		if (sam.lines.size() == 3)
		{
			TEST_CHECK(starts_with(sam.lines[1],
				std::string("SESSION CREATE STYLE=STREAM ID=") + conn.session_id() + " "));
			TEST_EQUAL(sam.lines[2], "NAMING LOOKUP NAME=ME");
		}

		error_code ignore;
		conn.close(ignore);
		sam.close();
		run_to_completion(ios);
	}
}

// a stream belongs to the session it was created for, even if that is replaced
// before the stream has told the SAM bridge which one it is
TORRENT_TEST(stream_keeps_session_id)
{
	io_context ios;
	scripted_sam sam1(ios);
	sam1.serve({"HELLO REPLY RESULT=OK VERSION=3.3\n",
		"SESSION STATUS RESULT=OK DESTINATION=foo\n",
		"SESSION STATUS RESULT=OK DESTINATION=foo\n",
		naming_reply_me});
	i2p_connection conn(ios);
	bool done = false;
	conn.open(
		"127.0.0.1", sam1.port(), i2p_session_options{}, [&](error_code const&) { done = true; });
	run_until(ios, done);
	TEST_CHECK(conn.is_open());
	std::string const session_id = conn.session_id();

	scripted_sam stream_sam(ios);
	stream_sam.serve({"HELLO REPLY RESULT=OK VERSION=3.1\n", "STREAM STATUS RESULT=OK\n"});
	i2p_stream s(ios);
	s.set_proxy("127.0.0.1", stream_sam.port());
	s.set_command(i2p_stream::cmd_connect);
	s.set_destination(decode_i2p_destination(local_dest));
	s.set_session_id(conn.session_id());
	bool connected = false;
	s.async_connect(tcp::endpoint(), [&](error_code const& ec) {
		TEST_CHECK(!ec);
		connected = true;
	});

	// this SAM bridge never answers
	scripted_sam sam2(ios);
	sam2.serve({});
	conn.open("127.0.0.1", sam2.port(), i2p_session_options{}, [](error_code const&) {});
	TEST_CHECK(conn.session_id() != session_id);
	run_until(ios, connected);

	TEST_EQUAL(stream_sam.lines.size(), 2);
	if (stream_sam.lines.size() == 2)
		TEST_CHECK(
			starts_with(stream_sam.lines[1], "STREAM CONNECT ID=" + session_id + " DESTINATION="));

	error_code ignore;
	s.close(ignore);
	conn.close(ignore);
	sam1.close();
	sam2.close();
	stream_sam.close();
	run_to_completion(ios);
}

// streams don't need anything newer than SAM 3.1. If the SAM bridge appends
// the ports to the destination of an incoming connection anyway, as SAM 3.2
// does, they are ignored
TORRENT_TEST(accept_ignores_ports)
{
	for (char const* const ports : {"", " FROM_PORT=0 TO_PORT=0"})
	{
		io_context ios;
		scripted_sam sam(ios);
		sam.serve({"HELLO REPLY RESULT=OK VERSION=3.1\n",
			"STREAM STATUS RESULT=OK\n" + local_dest + ports + "\n"});

		i2p_stream s(ios);
		s.set_proxy("127.0.0.1", sam.port());
		s.set_command(i2p_stream::cmd_accept);
		s.set_session_id("foo");
		bool done = false;
		error_code accept_ec;
		s.async_connect(tcp::endpoint(), [&](error_code const& ec) {
			accept_ec = ec;
			done = true;
		});
		run_until(ios, done);

		TEST_CHECK(!accept_ec);
		TEST_EQUAL(sam.lines.size(), 2);
		if (!sam.lines.empty())
			TEST_EQUAL(sam.lines[0], "HELLO VERSION MIN=3.1 MAX=3.1");
		TEST_CHECK(s.destination() == span<char const>(decode_i2p_destination(local_dest)));

		error_code ignore;
		s.close(ignore);
		sam.close();
		run_to_completion(ios);
	}
}

// the replies are "KEY=VALUE" pairs in any order, with some values quoted. Only
// an explicit RESULT=OK is a success
TORRENT_TEST(sam_reply_result)
{
	struct reply_t
	{
		char const* reply;
		i2p_error::i2p_error_code expected;
	};
	for (reply_t const& r : {
			 // this is what the Java SAM bridge replies to SESSION ADD
			 reply_t{"RESULT=OK ID=\"foo\" MESSAGE=\"ADD foo\"", i2p_error::no_error},
			 reply_t{"ID=\"foo\" RESULT=OK", i2p_error::no_error},
			 reply_t{"ID=\"foo\" MESSAGE=\"ADD foo\" RESULT=I2P_ERROR", i2p_error::i2p_error},
			 reply_t{"ID=\"foo\"", i2p_error::parse_failed},
			 reply_t{"MESSAGE=\"not RESULT=OK\"", i2p_error::parse_failed},
			 reply_t{"RESULT=", i2p_error::num_errors},
		 })
	{
		std::printf("reply: %s\n", r.reply);
		io_context ios;
		scripted_sam sam(ios);
		sam.serve({"HELLO REPLY RESULT=OK VERSION=3.1\n",
			std::string("SESSION STATUS ") + r.reply + "\n",
			naming_reply_me});

		i2p_connection conn(ios);
		bool done = false;
		error_code open_ec;
		conn.open("127.0.0.1", sam.port(), i2p_session_options{}, [&](error_code const& ec) {
			open_ec = ec;
			done = true;
		});
		run_until(ios, done);
		TEST_EQUAL(open_ec.value(), int(r.expected));
		TEST_EQUAL(conn.is_open(), r.expected == i2p_error::no_error);

		error_code ignore;
		conn.close(ignore);
		sam.close();
		run_to_completion(ios);
	}
}

namespace {

void open_sam_session(io_context& ios, i2p_connection& conn, scripted_sam& sam)
{
	bool done = false;
	error_code open_ec;
	conn.open("127.0.0.1", sam.port(), i2p_session_options{}, [&](error_code const& ec) {
		open_ec = ec;
		done = true;
	});
	run_until(ios, done);
	TEST_CHECK(!open_ec);
	TEST_CHECK(conn.is_open());
}

// runs until the condition is met, or fails the test
template <typename Pred>
void run_until_true(io_context& ios, Pred pred)
{
	ios.restart();
	auto const deadline = std::chrono::steady_clock::now() + 10s;
	while (!pred() && ios.run_one_until(deadline))
	{}
	TEST_CHECK(pred());
}

std::vector<std::string> const master_session_replies{"HELLO REPLY RESULT=OK VERSION=3.3\n",
	"SESSION STATUS RESULT=OK ID=\"foo\" MESSAGE=\"ADD foo\"\n",
	"SESSION STATUS RESULT=OK ID=\"foo\" MESSAGE=\"ADD foo\"\n",
	naming_reply_me};

}

// the Java SAM bridge ends the session if a PING isn't answered
TORRENT_TEST(sam_ping)
{
	io_context ios;
	scripted_sam sam(ios);
	auto replies = master_session_replies;
	// one PING before the reply to a lookup, and one right after it
	replies.push_back(
		"PING before\nNAMING REPLY RESULT=OK NAME=foo.i2p VALUE=foo-dest\nPING after\n");
	sam.serve(replies);
	i2p_connection conn(ios);
	open_sam_session(ios, conn, sam);

	auto const got = [&](char const* line) {
		return [&sam, line] {
			return std::count(sam.lines.begin(), sam.lines.end(), std::string(line)) == 1;
		};
	};

	// while idle
	sam.send("PING 1234 5678\n");
	run_until_true(ios, got("PONG 1234 5678"));
	sam.send("PING\n");
	run_until_true(ios, got("PONG"));
	TEST_CHECK(conn.is_open());

	// while waiting for a reply
	std::string dest;
	error_code lookup_ec;
	conn.async_name_lookup("foo.i2p", [&](error_code const& ec, char const* d) {
		lookup_ec = ec;
		if (d)
			dest = d;
	});
	run_until_true(ios, got("PONG after"));
	TEST_CHECK(got("PONG before")());
	TEST_CHECK(!lookup_ec);
	TEST_EQUAL(dest, "foo-dest");
	TEST_CHECK(conn.is_open());

	error_code ignore;
	conn.close(ignore);
	sam.close();
	run_to_completion(ios);
}

// the replies to a SAM bridge that doesn't read them must not pile up
TORRENT_TEST(sam_ping_replies_not_read)
{
	io_context ios;
	scripted_sam sam(ios);
	sam.serve(master_session_replies);
	i2p_connection conn(ios);
	open_sam_session(ios, conn, sam);

	sam.reading = false;
	std::string pings;
	for (int i = 0; i < 16; ++i)
		pings += "PING " + std::string(1000, 'a') + "\n";
	// this is a lot more than the socket buffers hold
	for (int i = 0; i < 4000 && conn.is_open(); ++i)
	{
		sam.send(pings);
		ios.restart();
		ios.poll();
	}
	TEST_CHECK(!conn.is_open());

	error_code ignore;
	conn.close(ignore);
	sam.close();
	run_to_completion(ios);
}

// the session is gone if the SAM bridge says so or closes the connection. It must
// be noticed without a lookup, for the session to be opened again
TORRENT_TEST(sam_session_ends_while_idle)
{
	for (char const* const line : {"",
			 "SESSION STATUS RESULT=I2P_ERROR MESSAGE=\"PONG timeout\"\n",
			 "SESSION STATUS RESULT=OK\n",
			 "bogus\n"})
	{
		std::printf("line: %s\n", line);
		io_context ios;
		scripted_sam sam(ios);
		sam.serve(master_session_replies);
		i2p_connection conn(ios);
		open_sam_session(ios, conn, sam);

		if (*line)
			sam.send(line);
		else
			sam.close_connection();
		run_until_true(ios, [&] { return !conn.is_open(); });
		TEST_CHECK(!conn.is_master_session());
		TEST_CHECK(conn.local_endpoint().empty());
		TEST_CHECK(conn.local_destination_hash().is_all_zeros());

		sam.serve(master_session_replies);
		open_sam_session(ios, conn, sam);

		error_code ignore;
		conn.close(ignore);
		sam.close();
		run_to_completion(ios);
	}
}

namespace {

// the SAM bridge replies to the commands creating a MASTER session with
// ``master_replies``, the last one of which is a failure. The session must be
// created by a new connection, as a plain STREAM session
void test_master_fallback(std::vector<std::string> master_replies)
{
	std::string const failure = master_replies.back();
	std::printf("failure %d: %s\n", int(master_replies.size()), failure.c_str());
	std::size_t const num_master_lines = master_replies.size();

	io_context ios;
	scripted_sam sam(ios);
	sam.serve(std::move(master_replies),
		{"HELLO REPLY RESULT=OK VERSION=3.1\n",
			"SESSION STATUS RESULT=OK DESTINATION=foo\n",
			naming_reply_me,
			"NAMING REPLY RESULT=OK NAME=foo.i2p VALUE=foo-dest\n"});

	i2p_connection conn(ios);
	i2p_session_options options;
	options.m_inbound_quantity = 7;
	int opened = 0;
	error_code open_ec;
	conn.open("127.0.0.1", sam.port(), options, [&](error_code const& ec) {
		open_ec = ec;
		++opened;
	});
	auto const r = std::make_shared<lookup_result>();
	conn.async_name_lookup("foo.i2p", record(r));
	run_until(ios, r->called);

	TEST_CHECK(!r->ec);
	TEST_CHECK(!open_ec);
	TEST_EQUAL(opened, 1);
	TEST_CHECK(conn.is_open());
	TEST_CHECK(!conn.is_master_session());

	TEST_EQUAL(sam.lines.size(), num_master_lines + 4);
	if (sam.lines.size() == num_master_lines + 4)
	{
		TEST_EQUAL(sam.lines[num_master_lines], "HELLO VERSION MIN=3.1 MAX=3.1");
		std::string const& create = sam.lines[num_master_lines + 1];
		TEST_CHECK(starts_with(
			create, std::string("SESSION CREATE STYLE=STREAM ID=") + conn.session_id() + " "));
		TEST_CHECK(create.find(" inbound.quantity=7 ") != std::string::npos);
		// the SAM bridge may still be using the ID of the failed session
		TEST_CHECK(sam.lines[1].find(conn.session_id()) == std::string::npos);
	}

	// the next session is another attempt at a MASTER session
	sam.close_connection();
	run_until_true(ios, [&] { return !conn.is_open(); });
	sam.serve(master_session_replies);
	open_sam_session(ios, conn, sam);
	TEST_CHECK(conn.is_master_session());

	error_code ignore;
	conn.close(ignore);
	sam.close();
	run_to_completion(ios);
}

}

// e.g. the Java SAM bridge can't create a MASTER session if its UDP port is
// taken. It leaves the connection open, i2pd closes it
TORRENT_TEST(sam_master_session_fallback)
{
	std::string const hello = master_session_replies[0];
	std::string const ok = master_session_replies[1];
	std::string const error =
		"SESSION STATUS RESULT=I2P_ERROR MESSAGE=\"Address already in use\"\n";
	test_master_fallback({hello, error});
	test_master_fallback({hello, ""});
	test_master_fallback({hello, ok, error});
	test_master_fallback({hello, ok, "SESSION STATUS RESULT=DUPLICATED_ID\n"});
	test_master_fallback({hello, ok, ""});
}

// there is only one more attempt, and none if the MASTER session wasn't what
// failed or the session was closed
TORRENT_TEST(sam_master_session_fallback_is_bounded)
{
	std::string const error = "SESSION STATUS RESULT=I2P_ERROR\n";
	std::vector<std::string> const stream_replies{
		"HELLO REPLY RESULT=OK VERSION=3.1\n", error, naming_reply_me};
	for (auto const& replies :
		{std::vector<std::string>{"HELLO REPLY RESULT=OK VERSION=3.3\n", error},
			std::vector<std::string>{"HELLO REPLY RESULT=OK VERSION=3.1\n", error},
			std::vector<std::string>{"HELLO REPLY RESULT=I2P_ERROR\n"},
			std::vector<std::string>{""}})
	{
		bool const fallback = replies.size() == 2 && replies[0] == master_session_replies[0];
		io_context ios;
		scripted_sam sam(ios);
		sam.serve(replies, stream_replies);
		i2p_connection conn(ios);
		int opened = 0;
		error_code open_ec;
		conn.open("127.0.0.1", sam.port(), i2p_session_options{}, [&](error_code const& ec) {
			open_ec = ec;
			++opened;
		});
		run_until_true(ios, [&] { return opened > 0; });
		ios.run_for(100ms);
		TEST_CHECK(open_ec);
		TEST_EQUAL(opened, 1);
		TEST_CHECK(!conn.is_open());
		TEST_EQUAL(sam.lines.size(), replies.size() + (fallback ? 2 : 0));
		sam.close();
		run_to_completion(ios);
	}

	// close the session while its MASTER session is being created
	io_context ios;
	scripted_sam sam(ios);
	sam.serve({master_session_replies[0]}, stream_replies);
	i2p_connection conn(ios);
	int opened = 0;
	error_code open_ec;
	conn.open("127.0.0.1", sam.port(), i2p_session_options{}, [&](error_code const& ec) {
		open_ec = ec;
		++opened;
	});
	run_until_true(ios, [&] { return sam.lines.size() == 2; });
	error_code ignore;
	conn.close(ignore);
	ios.run_for(100ms);
	TEST_EQUAL(open_ec, error_code(boost::asio::error::operation_aborted));
	TEST_EQUAL(opened, 1);
	TEST_EQUAL(sam.lines.size(), 2);
	sam.close();
	run_to_completion(ios);
}

// what is known about a session must not outlive it, and is not known until the
// new one is up
TORRENT_TEST(sam_session_replaced)
{
	io_context ios;
	scripted_sam sam1(ios);
	sam1.serve(master_session_replies);
	i2p_connection conn(ios);
	open_sam_session(ios, conn, sam1);
	TEST_CHECK(conn.is_master_session());
	TEST_EQUAL(conn.local_endpoint(), local_dest);

	auto const check_unknown = [&] {
		TEST_CHECK(!conn.is_master_session());
		TEST_CHECK(conn.local_endpoint().empty());
		TEST_CHECK(conn.local_destination_hash().is_all_zeros());
	};

	// this SAM bridge has a problem with our destination
	scripted_sam sam2(ios);
	sam2.serve({master_session_replies[0],
		master_session_replies[1],
		master_session_replies[2],
		"NAMING REPLY RESULT=KEY_NOT_FOUND NAME=ME\n"});
	bool done = false;
	error_code open_ec;
	conn.open("127.0.0.1", sam2.port(), i2p_session_options{}, [&](error_code const& ec) {
		open_ec = ec;
		done = true;
	});
	check_unknown();
	run_until_true(ios, [&] {
		check_unknown();
		return done;
	});
	TEST_EQUAL(open_ec, error_code(i2p_error::key_not_found));
	TEST_CHECK(!conn.is_open());

	scripted_sam sam3(ios);
	sam3.serve(master_session_replies);
	open_sam_session(ios, conn, sam3);
	TEST_CHECK(conn.is_master_session());
	error_code ignore;
	conn.close(ignore);
	check_unknown();
	sam1.close();
	sam2.close();
	sam3.close();
	run_to_completion(ios);
}
#else
TORRENT_TEST(dummy) {}
#endif
